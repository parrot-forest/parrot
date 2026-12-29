//! Scheme consumer -> host catalog -> mTLS -> separate thread actor process.
use super::*;
use parrot::thread::{ThreadActorSystem, ThreadContext};
use parrot_api::{
    actor::{Actor, ActorState, EmptyConfig},
    address::ActorRef,
    errors::ActorError,
    types::{ActorResult, BoxedActorRef, BoxedFuture, BoxedMessage},
};
use parrot_orchestration_parrot_adapter::{
    ActorNodeRequest, ActorNodeResponse, ActorRuntimeRegistry, ActorTellJournal, ActorTellOutcome,
    ActorTellReceipt,
};
use parrot_orchestration_runtime::CheckpointStore;
use parrot_orchestration_scheme_adapter::SchemeGraphHost;
use parrot_remote::{tls::TlsConfig, LocalLookup, NodeAddr, RemoteActorSystem, RemoteConfig};
use std::{
    fs,
    path::{Path, PathBuf},
};
use tokio::time::{sleep, timeout};

const ROOT: &str = "PARROT_TEST_SCHEME_REMOTE";
const SOURCE: &str = "orders.test";
const OTHER: &str = "ungranted.test";
const TARGET: &str = "payments.test";
const PATH: &str = "parrot://payments.test/settle";
const LIMIT: Duration = Duration::from_secs(10);

struct Lookup(Option<(Arc<ThreadActorSystem>, String)>);

#[async_trait]
impl LocalLookup for Lookup {
    async fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        let (system, local) = self.0.as_ref()?;
        if path != "/settle" {
            return None;
        }
        system.resolve_actor(local)
    }
}

struct Gateway(parrot_remote::RemoteGatewayImpl);

impl parrot::system::RemoteGateway for Gateway {
    fn lookup(&self, path: &str) -> Option<BoxedActorRef> {
        self.0.lookup(path)
    }
}

fn journal(root: &Path) -> ActorTellJournal {
    ActorTellJournal::new(
        catalog_store(&root.join("receipts")),
        "shop",
        "shop",
        "orders",
        PATH,
    )
    .unwrap()
}

struct Payments(PathBuf);

impl Actor for Payments {
    type Config = EmptyConfig;
    type Context = ThreadContext<Self>;
    fn state(&self) -> ActorState {
        ActorState::Running
    }
    fn use_async_handler(&self) -> bool {
        true
    }
    fn receive_message<'a>(
        &'a mut self,
        message: BoxedMessage,
        _: &'a mut Self::Context,
    ) -> BoxedFuture<'a, ActorResult<BoxedMessage>> {
        Box::pin(async move {
            let request = message
                .downcast::<ActorNodeRequest>()
                .map_err(|_| ActorError::MessageHandlingError("unexpected request".into()))?;
            assert_eq!(request.tenant_id, "shop");
            assert_eq!(request.application_id, "shop");
            assert!(!request.trace_id.is_empty());
            assert!(request.deadline_unix_ms.is_some());
            if request.input == OrchestrationValue::text("lookup") {
                return Ok(Box::new(ActorNodeResponse {
                    output: OrchestrationValue::text("verified"),
                }) as BoxedMessage);
            }
            let claim = journal(&self.0)
                .claim(&request)
                .await
                .unwrap()
                .expect("single claim");
            let lost = request.input == OrchestrationValue::text("commit-and-exit");
            let name = if lost { "lost" } else { "normal" };
            let receipt = claim.receipt(name, ActorTellOutcome::Completed).unwrap();
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(self.0.join(name))
                .unwrap();
            serde_json::to_writer(&file, &(&request.run_id, &request.operation_id, &receipt))
                .unwrap();
            file.sync_all().unwrap();
            if lost {
                std::process::exit(74);
            }
            claim.settle(&receipt).await.unwrap();
            Ok(Box::new(ActorNodeResponse {
                output: OrchestrationValue::Null,
            }) as BoxedMessage)
        })
    }
}

fn credentials(root: &Path) -> (TlsConfig, TlsConfig) {
    let mut params = rcgen::CertificateParams::default();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let key = rcgen::KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap().pem().into_bytes();
    let issuer = rcgen::Issuer::new(params, key);
    let node = |name: &str| {
        let mut params = rcgen::CertificateParams::new(vec![name.into()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        let key = rcgen::KeyPair::generate().unwrap();
        TlsConfig {
            cert_pem: params.signed_by(&key, &issuer).unwrap().pem().into_bytes(),
            key_pem: key.serialize_pem().into_bytes(),
            ca_pem: ca.clone(),
        }
    };
    let target = node(TARGET);
    fs::write(root.join("ca.pem"), target.ca_pem).unwrap();
    fs::write(root.join("cert.pem"), target.cert_pem).unwrap();
    fs::write(root.join("key.pem"), target.key_pem).unwrap();
    (node(SOURCE), node(OTHER))
}

fn config(name: &str, tls: TlsConfig) -> RemoteConfig {
    RemoteConfig::tcp(name, Some("127.0.0.1:0".parse().unwrap()))
        .with_mtls(tls, Vec::<String>::new())
}

async fn serve(root: PathBuf) {
    let tls = TlsConfig {
        cert_pem: fs::read(root.join("cert.pem")).unwrap(),
        key_pem: fs::read(root.join("key.pem")).unwrap(),
        ca_pem: fs::read(root.join("ca.pem")).unwrap(),
    };
    let local = ThreadActorSystem::shared(Default::default());
    let actor = local
        .spawn_root_typed_thread(Payments(root.clone()), EmptyConfig)
        .await
        .unwrap();
    let mut cfg = config(TARGET, tls);
    cfg.actor_acl = Some(serde_json::from_value(serde_json::json!({"/settle":[SOURCE]})).unwrap());
    let target =
        RemoteActorSystem::new(cfg, Arc::new(Lookup(Some((local, actor.path()))))).unwrap();
    target.start().await.unwrap();
    fs::write(
        root.join("addr.tmp"),
        target.local_addr().unwrap().to_string(),
    )
    .unwrap();
    fs::rename(root.join("addr.tmp"), root.join("addr")).unwrap();
    sleep(Duration::from_secs(40)).await;
    panic!("target never received the expected commit");
}

async fn launch(
    root: &Path,
    source: &Arc<RemoteActorSystem>,
    ungranted: TlsConfig,
) -> tokio::process::Child {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "control::remote::remote_actor_lost_business_reply",
            "--nocapture",
        ])
        .env(ROOT, root)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let addr = timeout(LIMIT, async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if let Ok(s) = fs::read_to_string(root.join("addr")) {
                break s.parse().unwrap();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let target = NodeAddr::tcp(TARGET, addr);
    let other = RemoteActorSystem::new(config(OTHER, ungranted), Arc::new(Lookup(None))).unwrap();
    other.start().await.unwrap();
    other.connect(&target).await.unwrap();
    let probe = parrot_orchestration_parrot_adapter::ActorCancelRequest {
        operation_id: "ungranted".into(),
        reason: "permission check".into(),
    };
    let denied = other
        .remote_ref(PATH)
        .unwrap()
        .send_with_timeout(Box::new(probe), Some(LIMIT))
        .await;
    assert!(
        matches!(denied, Err(ActorError::MessageHandlingError(detail))
        if detail == "forbidden: actor access denied")
    );
    other.shutdown().await.unwrap();
    source.connect(&target).await.unwrap();
    child
}

async fn scope(
    root: &Path,
    ask: Arc<dyn NodeExecutor>,
    tell: Arc<dyn NodeExecutor>,
    profile: ExecutionProfile,
) -> (parrot_scheme::Host, Context) {
    let mut flow = runtime(ask.clone()).flow().clone();
    flow.nodes = ["lookup", "pay"]
        .into_iter()
        .map(|id| NodeSpec {
            kind: format!("payment.{id}"),
            execution: profile.clone(),
            timeout_ms: Some(4000),
            ..node(id)
        })
        .collect();
    let template = InlineRuntime::new(
        "shop",
        "orders",
        flow,
        NodeRegistry::default()
            .with_executor("payment.lookup", ask)
            .with_executor("payment.pay", tell),
    )
    .unwrap();
    let store = catalog_store(&root.join("graphs"));
    let host = Arc::new(
        SchemeGraphHost::new(
            "shop",
            "operator",
            template,
            BudgetSnapshot::new(8, 8000),
            CapabilitySet::default(),
            2,
        )
        .unwrap()
        .with_durable_catalog("payments-1", store.clone(), store.clone(), store)
        .await
        .unwrap(),
    );
    let mut registry = Registry::new();
    host.bind_deploy(&mut registry, "graph.deploy/v1").unwrap();
    for (name, op) in [
        ("graph.start/v1", SchemeOperation::Start),
        ("graph.inspect/v1", SchemeOperation::Inspect),
        ("graph.resolve/v1", SchemeOperation::Resolve),
    ] {
        host.bind_operation(&mut registry, name, op).unwrap();
    }
    registry
        .scheme(
            "graph.build/v1",
            &["graph.deploy/v1"],
            r#"
        (import (rnrs) (parrot component) (parrot actor))
        (component-call "graph.deploy/v1"
            (list (car (request)) 1 (list (list "checkout" (cadr (request)))) '()))"#,
        )
        .unwrap();
    let vm = registry
        .for_tenant_with_options(
            "shop",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = vm
        .scope(
            &[
                "graph.deploy/v1",
                "graph.build/v1",
                "graph.start/v1",
                "graph.inspect/v1",
                "graph.resolve/v1",
            ],
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    (vm, ctx)
}

async fn inspect(ctx: &Context, name: &str, id: &str, expected: &str) -> Vec<Datum> {
    let query = args(&format!(r#"("{name}" 1 "{id}")"#));
    timeout(LIMIT, async {
        loop {
            if let Ok(Datum::List(values, None)) =
                ctx.invoke("graph.inspect/v1", query.clone()).await
            {
                if values[0] == Datum::String(expected.into()) {
                    return values;
                }
                assert!(
                    matches!(&values[0],Datum::String(s) if s=="running" || s=="accepted"),
                    "unexpected state {values:?}"
                );
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_actor_lost_business_reply() {
    if let Some(root) = std::env::var_os(ROOT) {
        serve(root.into()).await;
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (trusted, ungranted) = credentials(root);
    let source = RemoteActorSystem::new(config(SOURCE, trusted), Arc::new(Lookup(None))).unwrap();
    source.start().await.unwrap();
    let mut child = launch(root, &source, ungranted).await;
    let systems = ActorRuntimeRegistry::default();
    let handle = systems
        .dedicated("payments", "shop", "shop", Default::default(), 2)
        .unwrap();
    handle
        .system()
        .set_remote_gateway(Arc::new(Gateway(source.gateway())));
    let ask = Arc::new(handle.bind("shop", "shop", "payment.lookup", PATH).unwrap());
    let tell = Arc::new(
        handle
            .bind("shop", "shop", "payment.pay", PATH)
            .unwrap()
            .with_durable_tell(journal(root))
            .unwrap(),
    );
    let (vm, ctx) = scope(root, ask, tell, handle.profile()).await;
    for invalid in [PATH, "payment.pay", "parrot://payments.test/other"] {
        assert!(ctx
            .invoke(
                "graph.build/v1",
                args(&format!(r#"("unauthorized" "{invalid}")"#))
            )
            .await
            .is_err());
    }
    for name in ["lookup", "pay"] {
        ctx.invoke("graph.build/v1", args(&format!(r#"("{name}" "{name}")"#)))
            .await
            .unwrap();
    }
    ctx.invoke(
        "graph.start/v1",
        args(r#"("lookup" 1 "1" "start" "lookup")"#),
    )
    .await
    .unwrap();
    assert_eq!(
        inspect(&ctx, "lookup", "1", "completed").await[1],
        Datum::String("verified".into())
    );
    ctx.invoke("graph.start/v1", args(r#"("pay" 1 "2" "start" "normal")"#))
        .await
        .unwrap();
    assert_eq!(
        inspect(&ctx, "pay", "2", "completed").await[1],
        Datum::Symbol("null".into())
    );
    ctx.invoke(
        "graph.start/v1",
        args(r#"("pay" 1 "3" "start" "commit-and-exit")"#),
    )
    .await
    .unwrap();
    let status = timeout(LIMIT, child.wait()).await.unwrap().unwrap();
    assert_eq!(status.code(), Some(74));
    let lost = inspect(&ctx, "pay", "3", "unknown").await;
    let read = |name: &str| {
        serde_json::from_slice::<(String, String, ActorTellReceipt)>(
            &fs::read(root.join(name)).unwrap(),
        )
        .unwrap()
    };
    let (run, op, receipt) = read("lost");
    assert_eq!(lost[2], Datum::List(vec![Datum::String(op.clone())], None));
    drop((ctx, vm));
    systems.shutdown("payments", LIMIT).await.unwrap();
    source.shutdown().await.unwrap();

    // Rebuild the catalog with read-only journal executors and no transport.
    let recovery = Arc::new(journal(root));
    let (_new_vm, ctx) = scope(root, recovery.clone(), recovery.clone(), handle.profile()).await;
    let resolve = |key: &str| args(&format!(r#"("pay" 1 "3" "{key}" "{op}" null)"#));
    assert!(ctx
        .invoke("graph.resolve/v1", resolve("before-receipt"))
        .await
        .is_err());
    assert_eq!(inspect(&ctx, "pay", "3", "unknown").await, lost);
    let cp = catalog_store(&root.join("graphs"))
        .load(&run)
        .await
        .unwrap()
        .unwrap();
    let [active] = cp.active_nodes.as_slice() else {
        panic!("expected exactly one unresolved operation")
    };
    assert!(recovery
        .reconcile(&active.node, &active.context, &read("normal").2)
        .await
        .is_err());
    recovery
        .reconcile(&active.node, &active.context, &receipt)
        .await
        .unwrap();
    for _ in 0..2 {
        let result = ctx
            .invoke("graph.resolve/v1", resolve("from-ledger"))
            .await
            .unwrap();
        assert_eq!(result, Datum::String("completed".into()));
    }
    assert_eq!(
        inspect(&ctx, "pay", "3", "completed").await[1],
        Datum::Symbol("null".into())
    );
}
