use super::*;
use parrot_orchestration_scheme_adapter::SchemeGraphHost;
use parrot_scheme::{Host, HostOptions, ProtocolProfile};

const SOURCE: &str = r#"(import (rnrs) (parrot actor)) (string-append (request) "-priced")"#;
const GRAPH: &str =
    r#"("orders" 1 (("first" ("pricing" 1)) ("second" ("pricing" 1))) (("first" "second")))"#;

fn vm(tenant: &str) -> Host {
    Registry::new()
        .for_tenant_with_options(
            tenant,
            HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
        )
        .unwrap()
}

fn definition() -> NodeSpec {
    NodeSpec {
        kind: "orders.pricing.v1".into(),
        ..node("pricing")
    }
}

fn procedure(host: &Host, source: &str) -> SchemeNode {
    SchemeNode::new(
        host.scope(&[], Instant::now() + Duration::from_secs(30))
            .unwrap(),
        "pricing.ss",
        source,
    )
}

fn base() -> SchemeGraphHost {
    catalog_template(Arc::new(AtomicUsize::new(0)), "operator", 2)
}

fn bind_procedures(host: Arc<SchemeGraphHost>, tenant: &str) -> (Host, Context) {
    let mut registry = Registry::new();
    host.bind_register(&mut registry, "node.register/v1")
        .unwrap();
    host.bind_deploy(&mut registry, "graph.deploy/v1").unwrap();
    host.bind_operation(&mut registry, "graph.start/v1", SchemeOperation::Start)
        .unwrap();
    host.bind_operation(&mut registry, "graph.inspect/v1", SchemeOperation::Inspect)
        .unwrap();
    registry
        .scheme(
            "node.publish/v1",
            &["node.register/v1"],
            r#"
        (import (rnrs) (parrot component) (parrot actor))
        (component-call "node.register/v1" (list "pricing" 1 (request)))"#,
        )
        .unwrap();
    registry
        .scheme(
            "graph.publish/v1",
            &["graph.deploy/v1"],
            r#"
        (import (rnrs) (parrot component) (parrot actor))
        (component-call "graph.deploy/v1" (request))"#,
        )
        .unwrap();
    let host = registry
        .for_tenant_with_options(
            tenant,
            HostOptions::default().with_protocol_profile(ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let ctx = host
        .scope(
            &[
                "node.register/v1",
                "graph.deploy/v1",
                "graph.start/v1",
                "graph.inspect/v1",
                "node.publish/v1",
                "graph.publish/v1",
            ],
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    (host, ctx)
}

async fn check_run(ctx: &Context, id: &str) {
    ctx.invoke(
        "graph.start/v1",
        args(&format!(r#"("orders" 1 "{id}" "begin" "item")"#)),
    )
    .await
    .unwrap();
    let query = args(&format!(r#"("orders" 1 "{id}")"#));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Datum::List(fields, None)) =
                ctx.invoke("graph.inspect/v1", query.clone()).await
            {
                if fields[0] == Datum::String("completed".into()) {
                    assert_eq!(fields[1], Datum::String("item-priced-priced".into()));
                    break;
                }
                assert!(
                    matches!(&fields[0],Datum::String(s) if s=="accepted"||s=="running"),
                    "unexpected {fields:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn memory_procedure_admission_and_registration_are_separate() {
    let host = vm("shop");
    let other = vm("other");
    assert!(base()
        .with_memory_procedure(definition(), procedure(&other, SOURCE))
        .is_err());
    let mut denied = definition();
    denied.required_capabilities = CapabilitySet::default().grant("payment.admin");
    assert!(base()
        .with_memory_procedure(denied, procedure(&host, SOURCE))
        .is_err());
    let mut actor = definition();
    actor.execution = ExecutionProfile::ParrotActor {
        runtime_id: "shared".into(),
    };
    assert!(base()
        .with_memory_procedure(actor, procedure(&host, SOURCE))
        .is_err());
    let mut collision = definition();
    collision.kind = ACTIVITY.into();
    assert!(base()
        .with_memory_procedure(collision, procedure(&host, SOURCE))
        .is_err());
    let node = procedure(&host, SOURCE);
    let digest = Datum::String(node.source_sha256());
    let graph = Arc::new(base().with_memory_procedure(definition(), node).unwrap());
    let (_foreign, other) = bind_procedures(graph.clone(), "other");
    assert!(other
        .invoke("node.publish/v1", digest.clone())
        .await
        .is_err());
    let (_vm, ctx) = bind_procedures(graph, "shop");
    let deploy_only = ctx
        .restrict(&["graph.deploy/v1", "graph.publish/v1"])
        .unwrap();
    assert!(deploy_only
        .invoke("node.publish/v1", digest.clone())
        .await
        .is_err());
    assert!(deploy_only
        .invoke("graph.deploy/v1", args(r#"("pricing" 1 "ignored")"#))
        .await
        .is_err());
    assert!(ctx.invoke("node.register/v1", args(GRAPH)).await.is_err());
    assert!(ctx
        .invoke("node.publish/v1", Datum::String("0".repeat(64)))
        .await
        .is_err());
    assert!(ctx.invoke("graph.publish/v1", args(GRAPH)).await.is_err());
    assert_eq!(
        ctx.invoke("node.publish/v1", digest.clone()).await.unwrap(),
        Datum::Boolean(true)
    );
    ctx.invoke("node.publish/v1", digest).await.unwrap();
    for invalid in [
        r#"("pricing" 2 (("a" "agent")) ())"#,
        r#"("orders" 1 (("a" ("pricing" 2))) ())"#,
        r#"("orders" 1 (("a" "orders.pricing.v1")) ())"#,
        r#"("orders" 1 (("a" "pricing")) ())"#,
    ] {
        assert!(ctx.invoke("graph.publish/v1", args(invalid)).await.is_err());
    }
    deploy_only
        .invoke("graph.publish/v1", args(GRAPH))
        .await
        .unwrap();
    check_run(&ctx, "one").await;
    assert!(ctx
        .invoke(
            "graph.publish/v1",
            args(r#"("extra" 1 (("a" ("pricing" 1))) ())"#)
        )
        .await
        .is_err());
}

#[tokio::test]
async fn memory_procedure_revocation_blocks_new_bindings() {
    let host = vm("shop");
    let node = procedure(&host, SOURCE);
    let digest = Datum::String(node.source_sha256());
    let graph = Arc::new(base().with_memory_procedure(definition(), node).unwrap());
    let (_vm, ctx) = bind_procedures(graph, "shop");
    ctx.invoke("node.publish/v1", digest.clone()).await.unwrap();
    host.close();
    assert!(ctx.invoke("node.publish/v1", digest).await.is_err());
    assert!(ctx.invoke("graph.publish/v1", args(GRAPH)).await.is_err());
}

#[tokio::test]
async fn memory_procedure_registration_replays_and_rejects_changed_source() {
    const ROOT: &str = "PARROT_SCHEME_REGISTER_CHILD";
    let dir = tempfile::tempdir().unwrap();
    let child_root = std::env::var_os(ROOT).map(std::path::PathBuf::from);
    let root = child_root.as_deref().unwrap_or_else(|| dir.path());
    let open = |host: &Host, source: &str| {
        let store = catalog_store(root);
        base()
            .with_memory_procedure(definition(), procedure(host, source))
            .unwrap()
            .with_durable_catalog("shop-1", store.clone(), store.clone(), store)
    };
    if child_root.is_some() {
        let host = vm("shop");
        let digest = Datum::String(procedure(&host, SOURCE).source_sha256());
        let (_vm, one) = bind_procedures(Arc::new(open(&host, SOURCE).await.unwrap()), "shop");
        let (_peer, two) = bind_procedures(Arc::new(open(&host, SOURCE).await.unwrap()), "shop");
        let (a, b) = tokio::join!(
            one.invoke("node.publish/v1", digest.clone()),
            two.invoke("node.publish/v1", digest)
        );
        a.unwrap();
        b.unwrap();
        two.invoke("graph.publish/v1", args(GRAPH)).await.unwrap();
        check_run(&one, "before").await;
        return;
    }
    let child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact","control::registration::memory_procedure_registration_replays_and_rejects_changed_source","--nocapture"])
        .env(ROOT,root).kill_on_drop(true).output();
    let output = tokio::time::timeout(Duration::from_secs(20), child)
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let host = vm("shop");
    assert!(open(&host, "(import (rnrs)) 0").await.is_err());
    let (_vm, restored) = bind_procedures(Arc::new(open(&host, SOURCE).await.unwrap()), "shop");
    check_run(&restored, "after").await;
}
