//! Independent processes controlled by tools/orchestration_schema_failover.py.
use super::*;

mod approval;

type Bootstrap = (String, [u8; 32], [u8; 32], [u8; 32]);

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
    let (db, key, original) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let first = install(&store, original, &key, &snapshot, REVISION)
        .await
        .unwrap();
    let (_, registry) = store
        .restore(original, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    approval::prepare(&db, registry).await;
    let mut current = original;
    if matches!(case, "revoked" | "rotated") {
        store.revise_authority(1, None).await.unwrap();
        if case == "rotated" {
            let (new_key, trust) = issuer(3);
            store
                .revise_authority(2, Some(trust.public_key))
                .await
                .unwrap();
            install(&store, trust, &new_key, &snapshot, REVISION)
                .await
                .unwrap();
            current = trust;
        }
    }
    db.pool().close().await;
    (
        first.application,
        original.public_key,
        current.public_key,
        snapshot.digest(),
    )
}

async fn recover(case: &str, (app, old_key, new_key, digest): Bootstrap) {
    let db = PostgresAtomicDurableStore::new(
        pool().await,
        DurableNamespace::new(app, "consumer", "tenant-a", ""),
    );
    let direct: bool = sqlx::query_scalar(
        "select current_user = 'schema_reader' and inet_server_addr() is null
         and not pg_is_in_recovery() and current_setting('port') = '55434'
         and not has_table_privilege('orchestration_schema_authorities', 'INSERT,UPDATE,DELETE,TRUNCATE')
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
    let old = SchemaTrust {
        public_key: old_key,
        epoch: 1,
        minimum_revision: REVISION,
    };
    if matches!(case, "revoked" | "rotated") {
        assert!(matches!(
            store.restore(old, |_| panic!("old grant admitted")).await,
            Err(DurableError::Fenced)
        ));
    }
    if case == "revoked" {
        assert_eq!(store.authority().await.unwrap(), Some((2, None)));
        return;
    }
    let trust = SchemaTrust {
        public_key: new_key,
        epoch: if case == "rotated" { 3 } else { 1 },
        minimum_revision: REVISION,
    };
    let higher = SchemaTrust {
        minimum_revision: REVISION + 1,
        ..trust
    };
    assert!(matches!(
        store
            .restore(higher, |_| panic!("old revision admitted"))
            .await,
        Err(DurableError::Fenced)
    ));
    let (current, registry) = store
        .restore(trust, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    assert_eq!(current, store.release(trust.epoch, REVISION, digest));
    assert_eq!(registry.deployment_pin().unwrap(), Some(digest));
    let rebuilt = registry.deployment_snapshot(SCOPE, REVISION).unwrap();
    assert_eq!(rebuilt.digest(), digest);
    store.require_current(trust, &current).await.unwrap();
    approval::resume(&store, trust, &current, registry.clone()).await;
    if std::env::var("PARROT_SCHEMA_PHASE").as_deref() == Ok("offline") {
        store.require_current(trust, &current).await.unwrap();
        return;
    }
    run_price_node(registry.clone(), &current.application).await;
    store.require_current(trust, &current).await.unwrap();
    exercise(registry, rebuilt.as_bytes()).await;
}

#[tokio::test]
#[ignore = "requires the signed schema PostgreSQL promotion controller"]
async fn participant() {
    let case = std::env::var("PARROT_SCHEMA_CASE").unwrap();
    assert!(matches!(
        case.as_str(),
        "active" | "revoked" | "rotated" | "posted" | "unposted"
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
