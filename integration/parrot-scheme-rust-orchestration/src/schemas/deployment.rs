use super::*;
use parrot_orchestration_core::{SchemaError, SchemaSnapshot};
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(feature = "postgres-contracts")]
mod signed;

const SCOPE: &str = "billing/tenant-a";
const REVISION: u64 = 21;

async fn publish() -> SchemaSnapshot {
    let mut catalog = Registry::new();
    catalog
        .scheme(
            "invoice.schema/v1",
            &[],
            "(import (rnrs)) '(record (prices (list integer)) (paid bool))",
        )
        .unwrap();
    let host = catalog
        .for_tenant_with_options(
            "tenant-a",
            parrot_scheme::HostOptions::default()
                .with_protocol_profile(parrot_scheme::ProtocolProfile::PortableSExpr1),
        )
        .unwrap();
    let datum = host
        .scope(
            &["invoice.schema/v1"],
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap()
        .invoke("invoice.schema/v1", Datum::Boolean(false))
        .await
        .unwrap();
    let mut registry = SchemaRegistry::default();
    let scalar = registry
        .register_validator(
            Arc::new(SchemeSchema::compile("price", 1, "integer").unwrap()),
            CompatibilityMode::Exact,
            vec![],
        )
        .unwrap();
    registry.freeze(&scalar).unwrap();
    let invoice = registry
        .register_validator(
            Arc::new(SchemeSchema::from_datum("invoice", 1, &datum).unwrap()),
            CompatibilityMode::Exact,
            vec![scalar.clone()],
        )
        .unwrap();
    registry.freeze(&invoice).unwrap();
    let next = registry
        .register_validator(
            Arc::new(
                SchemeSchema::compile("invoice", 2, "(record (prices (list number)) (paid bool))")
                    .unwrap(),
            ),
            CompatibilityMode::Backward,
            vec![scalar],
        )
        .unwrap();
    registry.freeze(&next).unwrap();
    registry.deployment_snapshot(SCOPE, REVISION).unwrap()
}

async fn consume(bytes: &[u8], digest: [u8; 32]) {
    let registry = SchemeSchema::restore_registry(bytes, digest, SCOPE, REVISION).unwrap();
    exercise(registry, bytes).await;
}

async fn exercise(registry: SchemaRegistry, bytes: &[u8]) {
    let first = registry.get("invoice", 1).unwrap();
    let price = registry.get("price", 1).unwrap();
    let next = registry.get("invoice", 2).unwrap();
    registry
        .resolve_reference(&first.identity, &price.identity)
        .unwrap();
    assert!(registry
        .check_compatibility(&first.identity, &next.identity)
        .unwrap());
    assert_eq!(
        registry
            .deployment_snapshot(SCOPE, REVISION)
            .unwrap()
            .as_bytes(),
        bytes
    );
    let schema = first.descriptor.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let echo = Arc::new(MemoryNode::new(move |ctx| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(ctx.input)
    }));
    let mut flow = runtime(echo.clone()).flow().clone();
    flow.input_schema = schema.clone();
    flow.state_schema = schema.clone();
    flow.output_schema = schema.clone();
    flow.nodes[0].input_schema = schema.clone();
    flow.nodes[0].output_schema = schema;
    let engine = InlineRuntime::new(
        "billing",
        "consumer",
        flow,
        NodeRegistry::default().with_executor("scheme.node", echo),
    )
    .unwrap()
    .with_schema_registry(Arc::new(registry))
    .unwrap();
    let wrong = order(OrchestrationValue::text("5"));
    assert!(matches!(
        engine.run("invalid", wrong).await,
        Err(RuntimeError::InvalidInput(_))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let valid = order(OrchestrationValue::Integer(5));
    assert_eq!(
        engine.run("valid", valid.clone()).await.unwrap().output,
        valid
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn schema_pin_rejects_old_cached_receipts_and_checkpoint_replay() {
    let original = publish().await;
    let restore = |snapshot: &SchemaSnapshot, rev| {
        SchemeSchema::restore_registry(snapshot.as_bytes(), snapshot.digest(), SCOPE, rev).unwrap()
    };
    let current = restore(&original, REVISION);
    let next = current.deployment_snapshot(SCOPE, REVISION + 1).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let base = runtime(Arc::new(MemoryNode::new(move |ctx| {
        observed.fetch_add(1, Ordering::SeqCst);
        Ok(ctx.input)
    })));
    let store = Arc::new(MemoryCheckpointStore::default());
    let ledger = Arc::new(MemoryIdempotencyStore::default());
    let bind = |registry: SchemaRegistry| {
        base.clone()
            .with_schema_registry(Arc::new(registry))
            .unwrap()
    };
    let durable = |engine| DurableRuntime::new(engine, store.clone(), ledger.clone());
    let start = || OrchestrationValue::text("order");
    let result = durable(bind(current))
        .run("key", "run", start())
        .await
        .unwrap();
    assert_eq!(result.output, start());
    let cp = store.load("run").await.unwrap().unwrap();
    let same = bind(restore(&original, REVISION));
    same.validate_checkpoint(&cp).unwrap();
    durable(same).run("key", "run", start()).await.unwrap();
    let changed = bind(restore(&next, REVISION + 1));
    for engine in [
        changed.clone(),
        changed.deploy_flow(changed.flow().clone()).unwrap(),
        base,
    ] {
        assert!(matches!(
            durable(engine.clone()).run("key", "run", start()).await,
            Err(RuntimeError::InvalidInput(_))
        ));
        assert!(engine.validate_checkpoint(&cp).is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scheme_schema_deployment() {
    // The external controller supplies only bytes and the deployment pin.
    // Ordinary cargo test also exercises the full round trip.
    match std::env::var("PARROT_SCHEMA_ROLE").as_deref() {
        Ok("publish") => {
            let snapshot = publish().await;
            println!(
                "SCHEMA_BYTES {}",
                serde_json::to_string(snapshot.as_bytes()).unwrap()
            );
            println!(
                "SCHEMA_PIN {}",
                serde_json::to_string(&snapshot.digest()).unwrap()
            );
            println!("SCHEMA_PUBLISHED");
        }
        Ok("consume") => {
            let bytes: Vec<u8> =
                serde_json::from_str(&std::env::var("PARROT_SCHEMA_BYTES").unwrap()).unwrap();
            let digest =
                serde_json::from_str(&std::env::var("PARROT_SCHEMA_PIN").unwrap()).unwrap();
            consume(&bytes, digest).await;
            println!("SCHEMA_VALIDATED");
        }
        Err(std::env::VarError::NotPresent) => {
            let snapshot = publish().await;
            consume(snapshot.as_bytes(), snapshot.digest()).await;
        }
        _ => panic!("unknown schema role"),
    }
}

#[tokio::test]
async fn invalid_pin_scope_revision_or_compiler_never_installs_a_registry() {
    let snapshot = publish().await;
    let bytes = snapshot.as_bytes();
    let digest = snapshot.digest();
    let mut wrong = digest;
    wrong[0] ^= 1;
    for (pin, scope, rev) in [
        (wrong, SCOPE, REVISION),
        (digest, "billing/tenant-b", REVISION),
        (digest, SCOPE, REVISION - 1),
    ] {
        assert!(
            SchemaRegistry::restore_snapshot(bytes, pin, scope, rev, |_| {
                panic!("deployment must be checked before invoking any compiler")
            })
            .is_err()
        );
    }
    assert!(
        SchemaRegistry::restore_snapshot(bytes, digest, SCOPE, REVISION, |d| {
            Ok(Arc::new(
                SchemeSchema::compile(&d.id, d.version, "any").unwrap(),
            ))
        })
        .is_err()
    );
    assert!(matches!(
        SchemaRegistry::restore_snapshot(bytes, digest, SCOPE, REVISION, |d| {
            Err(SchemaError::Unbound(d.id.clone()))
        }),
        Err(SchemaError::Unbound(_))
    ));
}
