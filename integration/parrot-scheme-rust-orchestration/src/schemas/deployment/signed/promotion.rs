//! Independent processes controlled by tools/orchestration_schema_failover.py.
use super::*;

type Bootstrap = (String, [u8; 32], [u8; 32], [u8; 32]);

async fn deploy(case: &str) -> Bootstrap {
    let (db, key, original) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let first = install(&store, original, &key, &snapshot, REVISION)
        .await
        .unwrap();
    let mut current = original;
    if case != "active" {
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
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let old = SchemaTrust {
        public_key: old_key,
        epoch: 1,
        minimum_revision: REVISION,
    };
    if case != "active" {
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
    exercise(registry, rebuilt.as_bytes()).await;
}

#[tokio::test]
#[ignore = "requires the signed schema PostgreSQL promotion controller"]
async fn participant() {
    let case = std::env::var("PARROT_SCHEMA_CASE").unwrap();
    assert!(matches!(case.as_str(), "active" | "revoked" | "rotated"));
    let phase = std::env::var("PARROT_SCHEMA_PHASE").unwrap();
    match phase.as_str() {
        "deploy" => println!(
            "SCHEMA_BOOTSTRAP {}",
            serde_json::to_string(&deploy(&case).await).unwrap()
        ),
        "recover" => recover(&case, serde_json::from_reader(std::io::stdin()).unwrap()).await,
        _ => panic!("unexpected promotion phase"),
    }
    println!("SCHEMA_PHASE {phase} {case}");
}
