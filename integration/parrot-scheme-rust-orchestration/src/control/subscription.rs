use super::*;
use parrot_orchestration_core::{EventKind, OrchestrationEvent};
use parrot_orchestration_runtime::{AtomicDurableStore, CheckpointStore, MemoryAtomicDurableStore};
use parrot_orchestration_runtime::{
    CommandEnvelope, CommandResult, ControlPlaneError, DurableCommitRequest, DurableError,
    RunCheckpoint, RunInspection,
};
use parrot_orchestration_scheme_adapter::{
    SchemeEventSubscription, SchemeGraphHost, SubscriptionOperation,
};
use parrot_scheme::{Host, HostOptions, ProtocolProfile};

const POLL: &str = "events.poll/v1";
const ACK: &str = "events.ack/v1";
const READ: &str = "script.poll/v1";
const CONFIRM: &str = "script.ack/v1";

#[derive(Default)]
struct FaultStore {
    store: MemoryAtomicDurableStore,
    ambiguous_at: AtomicUsize,
    writes: AtomicUsize,
}

#[async_trait]
impl CheckpointStore for FaultStore {
    async fn load(&self, key: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.store.load(key).await
    }
    async fn save(&self, _: RunCheckpoint) -> Result<(), DurableError> {
        panic!("unconditional cursor write")
    }
}

#[async_trait]
impl AtomicDurableStore for FaultStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        let revision = request.checkpoint.checkpoint_version;
        self.store.commit(request).await?;
        self.writes.fetch_add(1, Ordering::SeqCst);
        if revision == self.ambiguous_at.load(Ordering::SeqCst) as u64 {
            return Err(DurableError::Unknown {
                operation_id: "cursor".into(),
                reason: "lost response after commit".into(),
            });
        }
        Ok(())
    }
}

#[derive(Default)]
struct Feed {
    length: AtomicUsize,
    replaced: AtomicUsize,
}

#[async_trait]
impl OrchestrationControlPlane for Feed {
    async fn submit(&self, _: CommandEnvelope) -> Result<CommandResult, ControlPlaneError> {
        panic!("observation must not issue commands")
    }
    async fn inspect(&self, _: &str, _: &str) -> Result<RunInspection, ControlPlaneError> {
        panic!("only read the authorized event page")
    }
    async fn events(
        &self,
        _: &str,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<OrchestrationEvent>, ControlPlaneError> {
        Ok((after as usize..self.length.load(Ordering::SeqCst))
            .take(limit)
            .map(|i| OrchestrationEvent {
                event_id: format!("event-{i}"),
                run_id: run.into(),
                step_id: None,
                node_id: None,
                kind: EventKind::NodeCompleted,
                payload: Some(OrchestrationValue::Bool(
                    self.replaced.load(Ordering::SeqCst) == i + 1,
                )),
            })
            .collect())
    }
}

#[tokio::test]
async fn subscription_ambiguous_commit_truncation_and_pending_digest() {
    let feed = Arc::new(Feed::default());
    let control = Arc::new(
        SchemeControl::new(
            feed.clone(),
            orders(Arc::default()).inline_runtime(),
            "operator",
            BudgetSnapshot::new(10, 5000),
            CapabilitySet::default(),
        )
        .unwrap(),
    );
    let store = Arc::new(FaultStore::default());
    let sub = Arc::new(SchemeEventSubscription::new(store.clone(), "audit", 2).unwrap());
    let mut registry = Registry::new();
    sub.bind_control(
        &mut registry,
        POLL,
        control.clone(),
        SubscriptionOperation::Poll,
    )
    .unwrap();
    sub.bind_control(
        &mut registry,
        ACK,
        control.clone(),
        SubscriptionOperation::Ack,
    )
    .unwrap();
    let (_host, ctx) = services(registry, "shop");
    let poll = args(r#"("42" 0)"#);
    store.ambiguous_at.store(1, Ordering::SeqCst);
    feed.length.store(2, Ordering::SeqCst);
    assert!(matches!(
        ctx.invoke(POLL, poll.clone()).await,
        Err(Error::OutcomeUnknown)
    ));
    let first = ctx.invoke(POLL, poll.clone()).await.unwrap();
    let Datum::List(fields, None) = &first else {
        panic!()
    };
    assert_eq!(
        fields[1],
        args(r#"(("event-0" "NodeCompleted") ("event-1" "NodeCompleted"))"#)
    );
    let receipt = Datum::List(vec![Datum::String("42".into()), fields[0].clone()], None);
    for (length, replaced) in [(1, 0), (2, 1)] {
        feed.length.store(length, Ordering::SeqCst);
        feed.replaced.store(replaced, Ordering::SeqCst);
        assert!(matches!(
            ctx.invoke(POLL, poll.clone()).await,
            Err(Error::Integrity)
        ));
        assert!(matches!(
            ctx.invoke(ACK, receipt.clone()).await,
            Err(Error::Integrity)
        ));
    }
    feed.replaced.store(0, Ordering::SeqCst);
    feed.length.store(3, Ordering::SeqCst);
    assert_eq!(ctx.invoke(POLL, poll.clone()).await.unwrap(), first);
    store.ambiguous_at.store(2, Ordering::SeqCst);
    assert!(matches!(
        ctx.invoke(ACK, receipt.clone()).await,
        Err(Error::OutcomeUnknown)
    ));
    assert_eq!(
        ctx.invoke(ACK, receipt).await.unwrap(),
        Datum::Boolean(true)
    );
    feed.length.store(1, Ordering::SeqCst);
    assert!(matches!(
        ctx.invoke(POLL, poll.clone()).await,
        Err(Error::Integrity)
    ));
    assert_eq!(store.writes.load(Ordering::SeqCst), 2);
    feed.length.store(2, Ordering::SeqCst);
    let (result, _) = tokio::join!(ctx.invoke(POLL, args(r#"("42" 2000)"#)), async {
        tokio::time::sleep(Duration::from_millis(70)).await;
        feed.length.store(3, Ordering::SeqCst);
    });
    assert_eq!(
        unpack(&result.unwrap()).1,
        args(r#"("event-2" "NodeCompleted")"#)
    );
    assert_eq!(store.writes.load(Ordering::SeqCst), 3);
}

fn services(mut registry: Registry, tenant: &str) -> (Host, Context) {
    for (script, key) in [(READ, POLL), (CONFIRM, ACK)] {
        let source = format!(
            r#"(import (rnrs) (parrot actor) (parrot component))
            (component-call "{key}" (request))"#
        );
        registry.scheme(script, &[key], &source).unwrap();
    }
    let host = registry
        .for_tenant_with_options(
            tenant,
            HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = host
        .scope(
            &[POLL, ACK, READ, CONFIRM],
            Instant::now() + Duration::from_secs(20),
        )
        .unwrap();
    (host, ctx)
}

fn subscriber<S: AtomicDurableStore + CheckpointStore + 'static>(
    control: Arc<SchemeControl>,
    store: Arc<S>,
    consumer: &str,
    tenant: &str,
) -> (Host, Context) {
    let sub = Arc::new(SchemeEventSubscription::new(store, consumer, 1).unwrap());
    let mut registry = Registry::new();
    sub.bind_control(
        &mut registry,
        POLL,
        control.clone(),
        SubscriptionOperation::Poll,
    )
    .unwrap();
    sub.bind_control(&mut registry, ACK, control, SubscriptionOperation::Ack)
        .unwrap();
    services(registry, tenant)
}

fn unpack(batch: &Datum) -> (Datum, Datum) {
    let Datum::List(fields, None) = batch else {
        panic!("{batch:?}")
    };
    let [token @ Datum::String(_), Datum::List(events, None)] = fields.as_slice() else {
        panic!()
    };
    assert_eq!(events.len(), 1);
    assert!(matches!(&events[0],Datum::List(fields,None) if fields.len()==2));
    (token.clone(), events[0].clone())
}

fn ack(batch: &Datum) -> Datum {
    Datum::List(vec![Datum::String("42".into()), unpack(batch).0], None)
}

async fn completed() -> (Arc<SchemeControl>, Vec<Datum>) {
    let (_, control) = bind(orders(Arc::default()).inline_runtime());
    let (_host, ctx) = deploy(&control, "shop");
    ctx.invoke("orders.start/v1", args(r#"("42" "start" "paid")"#))
        .await
        .unwrap();
    observe(&ctx, "completed").await;
    let Datum::List(events, None) = ctx
        .invoke("orders.events/v1", args(r#"("42" 0 64)"#))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(events.len() >= 3);
    (control, events)
}

#[tokio::test]
async fn subscription_concurrent_read_ack_permissions_and_boundaries() {
    let (control, events) = completed().await;
    let store = Arc::new(MemoryAtomicDurableStore::default());
    for (id, n) in [("", 1), ("demo", 0), ("demo", 65)] {
        assert!(SchemeEventSubscription::new(store.clone(), id, n).is_err());
    }
    let open = |id, tenant| subscriber(control.clone(), store.clone(), id, tenant);
    let (_first, a) = open("audit", "shop");
    let (_second, b) = open("audit", "shop");
    let (_other, other) = open("support", "shop");
    let (_foreign, foreign) = open("audit", "other");
    let poll = args(r#"("42" 0)"#);
    let (one, two) = tokio::join!(a.invoke(READ, poll.clone()), b.invoke(READ, poll.clone()));
    let first = one.unwrap();
    assert_eq!(first, two.unwrap());
    assert_eq!(unpack(&first).1, events[0]);
    let read_only = a.restrict(&[POLL, READ]).unwrap();
    assert!(read_only.invoke(ACK, ack(&first)).await.is_err());
    assert!(a
        .restrict(&[ACK])
        .unwrap()
        .invoke(POLL, poll.clone())
        .await
        .is_err());
    assert!(foreign.invoke(POLL, poll.clone()).await.is_err());
    assert!(foreign.invoke(ACK, ack(&first)).await.is_err());
    let alt = other.invoke(POLL, poll.clone()).await.unwrap();
    assert_eq!(unpack(&alt).1, events[0]);
    assert_ne!(unpack(&alt).0, unpack(&first).0);
    assert!(other.invoke(ACK, ack(&first)).await.is_err());
    for invalid in [r#"("42" 30001)"#, r#"("42" -1)"#, r#"("42" "audit" 0)"#] {
        assert!(a.invoke(POLL, args(invalid)).await.is_err());
    }
    assert!(a.invoke(ACK, args(r#"("42" "bad")"#)).await.is_err());
    assert_eq!(a.invoke(POLL, poll.clone()).await.unwrap(), first);
    let (one, two) = tokio::join!(
        a.invoke(CONFIRM, ack(&first)),
        b.invoke(CONFIRM, ack(&first))
    );
    assert_eq!(one.unwrap(), Datum::Boolean(true));
    assert_eq!(two.unwrap(), Datum::Boolean(true));
    for expected in &events[1..] {
        let page = b.invoke(POLL, poll.clone()).await.unwrap();
        assert_eq!(&unpack(&page).1, expected);
        b.invoke(ACK, ack(&page)).await.unwrap();
        assert!(a.invoke(ACK, ack(&first)).await.is_err());
    }
    assert_eq!(
        a.invoke(POLL, poll.clone()).await.unwrap(),
        Datum::Boolean(false)
    );
    let start = Instant::now();
    assert_eq!(
        b.invoke(POLL, args(r#"("42" 60)"#)).await.unwrap(),
        Datum::Boolean(false)
    );
    assert!(start.elapsed() >= Duration::from_millis(50));
    let short = _second
        .scope(&[POLL], Instant::now() + Duration::from_millis(50))
        .unwrap();
    let wait = args(r#"("42" 30000)"#);
    assert!(matches!(
        short.invoke(POLL, wait.clone()).await,
        Err(Error::Deadline | Error::OutcomeUnknown)
    ));
    let (result, _) = tokio::join!(b.invoke(POLL, wait), async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        _second.close();
    });
    assert!(matches!(
        result,
        Err(Error::Revoked | Error::OutcomeUnknown)
    ));
    assert_eq!(other.invoke(POLL, poll).await.unwrap(), alt);
}

async fn graph(dir: &std::path::Path) -> (Arc<SchemeGraphHost>, Host, Context) {
    let store = catalog_store(dir);
    let graph = Arc::new(
        catalog_template(Arc::default(), "operator", 1)
            .with_durable_catalog("orders-1", store.clone(), store.clone(), store.clone())
            .await
            .unwrap(),
    );
    let sub = Arc::new(SchemeEventSubscription::new(store, "audit", 1).unwrap());
    let mut registry = Registry::new();
    sub.bind_graph(
        &mut registry,
        POLL,
        graph.clone(),
        SubscriptionOperation::Poll,
    )
    .unwrap();
    sub.bind_graph(
        &mut registry,
        ACK,
        graph.clone(),
        SubscriptionOperation::Ack,
    )
    .unwrap();
    let (host, ctx) = services(registry, "shop");
    (graph, host, ctx)
}

#[tokio::test]
async fn subscription_process_restart_replays_only_without_ack() {
    let poll = args(r#"("checkout" 1 "42" 0)"#);
    if let Some(path) = std::env::var_os("PARROT_SUBSCRIPTION_FIXTURE") {
        let dir = std::path::Path::new(&path);
        let (_, _host, ctx) = graph(dir).await;
        let first = args(&std::fs::read_to_string(dir.join("pending.scm")).unwrap());
        let current = ctx.invoke(READ, poll.clone()).await.unwrap();
        let confirm = Datum::List(
            vec![
                Datum::String("checkout".into()),
                args("1"),
                Datum::String("42".into()),
                unpack(&first).0,
            ],
            None,
        );
        if std::env::var_os("PARROT_SUBSCRIPTION_CONFIRMED").is_none() {
            assert_eq!(current, first);
        } else {
            assert_ne!(unpack(&current).1, unpack(&first).1);
        }
        ctx.invoke(CONFIRM, confirm).await.unwrap();
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    {
        let (graph, _host, ctx) = graph(dir.path()).await;
        let (_owner, owner) = catalog_scope(graph, "shop");
        owner
            .invoke("graph.deploy/v1", args(CHECKOUT))
            .await
            .unwrap();
        owner
            .invoke(
                "graph.start/v1",
                args(r#"("checkout" 1 "42" "begin" "paid")"#),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(Datum::List(f, None)) = owner
                    .invoke("graph.inspect/v1", args(r#"("checkout" 1 "42")"#))
                    .await
                {
                    if f[0] == Datum::String("completed".into()) {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(ctx
            .invoke(POLL, args(r#"("checkout" 2 "42" 0)"#))
            .await
            .is_err());
        let first = ctx.invoke(READ, poll).await.unwrap();
        std::fs::write(
            dir.path().join("pending.scm"),
            parrot_scheme::render_portable_sexpr(&first).unwrap(),
        )
        .unwrap();
    }
    for confirmed in [false, true] {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "control::subscription::subscription_process_restart_replays_only_without_ack",
                "--nocapture",
            ])
            .env("PARROT_SUBSCRIPTION_FIXTURE", dir.path())
            .env_remove("PARROT_SUBSCRIPTION_CONFIRMED");
        if confirmed {
            command.env("PARROT_SUBSCRIPTION_CONFIRMED", "yes");
        }
        let out = command.output().unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
