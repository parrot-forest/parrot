//! Independent processes controlled by tools/orchestration_schema_failover.py.
use super::*;

mod approval;

type Bootstrap = (String, [u8; 32], u64, [u8; 32]);

async fn run_price_node(registry: SchemaRegistry, application: &str) {
    let price = registry.get("price", 1).unwrap().descriptor.clone();
    let host = Registry::new().for_tenant("tenant-a").unwrap();
    let executor = Arc::new(SchemeNode::new(
        context(&host),
        "increment-price.ss",
        "(import (rnrs) (parrot actor)) (+ (request) 1)",
    ));
    let mut flow = runtime(executor.clone()).flow().clone();
    flow.input_schema = price.clone();
    flow.state_schema = price.clone();
    flow.output_schema = price.clone();
    flow.nodes[0].input_schema = price.clone();
    flow.nodes[0].output_schema = price;
    let engine = InlineRuntime::new(
        application,
        "consumer",
        flow,
        NodeRegistry::default().with_executor("scheme.node", executor),
    )
    .unwrap()
    .with_schema_registry(Arc::new(registry))
    .unwrap();
    assert!(matches!(
        engine
            .run("invalid-price", OrchestrationValue::text("5"))
            .await,
        Err(RuntimeError::InvalidInput(_))
    ));
    let result = engine
        .run("valid-price", OrchestrationValue::Integer(5))
        .await
        .unwrap();
    assert_eq!(result.output, OrchestrationValue::Integer(6));
    println!("SCHEMA_VM validated 5 6");
}

async fn deploy(case: &str) -> Bootstrap {
    let db = database().await;
    let (admin, mut root) = grants::root();
    let (key, original) = issuer(1);
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    grants::publish(&store, &admin, root, 1, Some(original.public_key)).await;
    let first = store.release(1, REVISION, snapshot.digest());
    store
        .install_authorized(
            root,
            &first,
            &sign(&key, &first),
            snapshot.as_bytes(),
            SchemeSchema::compile_descriptor,
        )
        .await
        .unwrap();
    let (_, registry) = store
        .restore_authorized(root, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    approval::prepare(&db, registry).await;
    let mut epoch = 1;
    if case == "root-rotated" {
        let (next_admin, mut next_root) = grants::root();
        next_root.minimum_epoch = 2;
        grants::rotate(
            &store,
            (&admin, root),
            (&next_admin, next_root),
            original.public_key,
        )
        .await
        .unwrap();
        assert!(store.require_authorized(root, &first).await.is_err());
        assert!(store.require_authorized(next_root, &first).await.is_err());
        let next = store.release(2, REVISION, snapshot.digest());
        store
            .install_authorized(
                next_root,
                &next,
                &sign(&key, &next),
                snapshot.as_bytes(),
                SchemeSchema::compile_descriptor,
            )
            .await
            .unwrap();
        assert!(store
            .restore_authorized(root, |_| panic!("old root admitted"))
            .await
            .is_err());
        root = next_root;
        epoch = 2;
        println!("SCHEMA_ROOT transitioned 1 2");
    }
    if matches!(case, "revoked" | "rotated") {
        grants::publish(&store, &admin, root, 2, None).await;
        epoch = 2;
        if case == "rotated" {
            let (new_key, trust) = issuer(3);
            grants::publish(&store, &admin, root, 3, Some(trust.public_key)).await;
            assert_ne!(trust.public_key, original.public_key);
            let next = store.release(3, REVISION, snapshot.digest());
            store
                .install_authorized(
                    root,
                    &next,
                    &sign(&new_key, &next),
                    snapshot.as_bytes(),
                    SchemeSchema::compile_descriptor,
                )
                .await
                .unwrap();
            epoch = 3;
        }
    }
    db.pool().close().await;
    (first.application, root.public_key, epoch, snapshot.digest())
}

async fn recover(case: &str, (app, public_key, epoch, digest): Bootstrap) {
    let db = PostgresAtomicDurableStore::new(
        pool().await,
        DurableNamespace::new(app, "consumer", "tenant-a", ""),
    );
    let direct: bool = sqlx::query_scalar(
        "select current_user = 'schema_reader' and inet_server_addr() is null
         and not pg_is_in_recovery() and current_setting('port') = '55434'
         and not has_table_privilege('orchestration_schema_authorities', 'INSERT,UPDATE,DELETE,TRUNCATE')
         and not has_table_privilege('orchestration_schema_grants', 'INSERT,UPDATE,DELETE,TRUNCATE')
         and not has_table_privilege('orchestration_schema_deployments', 'INSERT,UPDATE,DELETE,TRUNCATE')",
    )
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(direct);
    println!(
        "SCHEMA_BACKEND {} promoted unix reader",
        std::env::consts::OS
    );
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let root = SchemaTrustRoot {
        public_key,
        minimum_epoch: epoch,
        minimum_revision: REVISION,
    };
    let grant = store.verified_grant(root).await.unwrap();
    assert_eq!(grant.epoch, epoch);
    println!("SCHEMA_AUTHORITY {epoch} {}", grant.issuer.is_some());
    if case == "revoked" {
        assert!(matches!(
            store
                .restore_authorized(root, |_| panic!("revoked grant admitted"))
                .await,
            Err(DurableError::Fenced)
        ));
        assert_eq!(store.authority().await.unwrap(), Some((2, None)));
        return;
    }
    let higher = SchemaTrustRoot {
        minimum_revision: REVISION + 1,
        ..root
    };
    assert!(matches!(
        store
            .restore_authorized(higher, |_| panic!("old revision admitted"))
            .await,
        Err(DurableError::Fenced)
    ));
    let (current, registry) = store
        .restore_authorized(root, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    assert_eq!(current, store.release(epoch, REVISION, digest));
    assert_eq!(registry.deployment_pin().unwrap(), Some(digest));
    let rebuilt = registry.deployment_snapshot(SCOPE, REVISION).unwrap();
    assert_eq!(rebuilt.digest(), digest);
    store.require_authorized(root, &current).await.unwrap();
    approval::resume(&store, root, &current, registry.clone()).await;
    if std::env::var("PARROT_SCHEMA_PHASE").as_deref() == Ok("offline") {
        store.require_authorized(root, &current).await.unwrap();
        return;
    }
    run_price_node(registry.clone(), &current.application).await;
    store.require_authorized(root, &current).await.unwrap();
    exercise(registry, rebuilt.as_bytes()).await;
}

#[tokio::test]
#[ignore = "requires the signed schema PostgreSQL promotion controller"]
async fn participant() {
    let case = std::env::var("PARROT_SCHEMA_CASE").unwrap();
    assert!(matches!(
        case.as_str(),
        "active" | "revoked" | "rotated" | "root-rotated" | "posted" | "unposted"
    ));
    let phase = std::env::var("PARROT_SCHEMA_PHASE").unwrap();
    match phase.as_str() {
        "invoice" => approval::ledger::write(&case).await,
        "dispatch" => {
            approval::ledger::dispatch(serde_json::from_reader(std::io::stdin()).unwrap()).await
        }
        "deploy" => println!(
            "SCHEMA_BOOTSTRAP {}",
            serde_json::to_string(&deploy(&case).await).unwrap()
        ),
        "recover" | "offline" => {
            recover(&case, serde_json::from_reader(std::io::stdin()).unwrap()).await
        }
        _ => panic!("unexpected promotion phase"),
    }
    println!("SCHEMA_PHASE {phase} {case}");
}
