use super::*;
use parrot_orchestration_durable::postgres::{
    schema_deployment::{
        PostgresSchemaDeployments, SchemaAuthorityGrant, SchemaRelease, SchemaTrust,
        SchemaTrustRoot,
    },
    PostgresAtomicDurableStore,
};
use parrot_orchestration_runtime::{DurableError, DurableNamespace};
use ring::signature::{Ed25519KeyPair, KeyPair};
use sqlx::PgPool;

mod grants;
mod promotion;

async fn pool() -> PgPool {
    let url = std::env::var("PARROT_ORCHESTRATION_DATABASE_URL")
        .expect("postgres-contracts requires a disposable PostgreSQL database");
    PgPool::connect(&url).await.unwrap()
}

fn issuer(epoch: u64) -> (Ed25519KeyPair, SchemaTrust) {
    let key = Ed25519KeyPair::from_pkcs8(
        Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    let public_key = key.public_key().as_ref().try_into().unwrap();
    (
        key,
        SchemaTrust {
            epoch,
            public_key,
            minimum_revision: REVISION,
        },
    )
}

async fn database() -> PostgresAtomicDurableStore {
    let pool = pool().await;
    let app: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let db = PostgresAtomicDurableStore::new(
        pool,
        DurableNamespace::new(app, "consumer", "tenant-a", ""),
    );
    db.migrate().await.unwrap();
    db
}

async fn setup() -> (PostgresAtomicDurableStore, Ed25519KeyPair, SchemaTrust) {
    let db = database().await;
    let (key, trust) = issuer(1);
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    assert_eq!(store.authority().await.unwrap(), None);
    store
        .revise_authority(0, Some(trust.public_key))
        .await
        .unwrap();
    (db, key, trust)
}

fn sign(key: &Ed25519KeyPair, release: &SchemaRelease) -> Vec<u8> {
    key.sign(&release.signing_bytes().unwrap())
        .as_ref()
        .to_vec()
}

async fn install(
    store: &PostgresSchemaDeployments<'_>,
    trust: SchemaTrust,
    key: &Ed25519KeyPair,
    snapshot: &SchemaSnapshot,
    revision: u64,
) -> Result<SchemaRelease, DurableError> {
    let release = store.release(trust.epoch, revision, snapshot.digest());
    store
        .install(
            trust,
            &release,
            &sign(key, &release),
            snapshot.as_bytes(),
            SchemeSchema::compile_descriptor,
        )
        .await?;
    Ok(release)
}

#[tokio::test]
async fn restart_rebuilds_the_signed_scheme_registry_and_runs_the_flow() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let release = install(&store, trust, &key, &snapshot, REVISION)
        .await
        .unwrap();
    assert_eq!(
        install(&store, trust, &key, &snapshot, REVISION)
            .await
            .unwrap(),
        release
    );
    let ns = db.namespace().clone();
    db.pool().close().await;
    let reopened = PostgresAtomicDurableStore::new(pool().await, ns);
    let reader = PostgresSchemaDeployments::new(&reopened, SCOPE).unwrap();
    let (current, registry) = reader
        .restore(trust, SchemeSchema::compile_descriptor)
        .await
        .unwrap();
    assert_eq!(current, release);
    assert_eq!(registry.deployment_pin().unwrap(), Some(snapshot.digest()));
    exercise(registry, snapshot.as_bytes()).await;
}

#[tokio::test]
async fn invalid_releases_never_replace_the_registry() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let release = install(&store, trust, &key, &snapshot, REVISION)
        .await
        .unwrap();
    let signature = sign(&key, &release);
    let mut wrong = release.clone();
    wrong.tenant = "tenant-b".into();
    for (r, sig, bytes) in [
        (&wrong, sign(&key, &wrong), snapshot.as_bytes()),
        (&release, vec![0; 64], snapshot.as_bytes()),
        (&release, signature.clone(), &snapshot.as_bytes()[1..]),
    ] {
        assert!(matches!(
            store
                .install(trust, r, &sig, bytes, |_| panic!(
                    "invalid bytes reached compiler"
                ))
                .await,
            Err(DurableError::Conflict)
        ));
    }
    // A valid signature over a mismatched manifest must not advance the floor.
    assert!(install(&store, trust, &key, &snapshot, REVISION + 2)
        .await
        .is_err());
    let next = SchemaRegistry::default()
        .deployment_snapshot(SCOPE, REVISION + 1)
        .unwrap();
    let other = PostgresSchemaDeployments::new(&db, "different").unwrap();
    assert!(other
        .restore(trust, SchemeSchema::compile_descriptor)
        .await
        .is_err());
    for invalid in [
        SchemaTrust {
            minimum_revision: REVISION + 1,
            ..trust
        },
        SchemaTrust {
            public_key: issuer(1).1.public_key,
            ..trust
        },
        SchemaTrust { epoch: 2, ..trust },
    ] {
        assert!(matches!(
            store
                .restore(invalid, SchemeSchema::compile_descriptor)
                .await,
            Err(DurableError::Fenced)
        ));
    }
    store.require_current(trust, &release).await.unwrap();
    install(&store, trust, &key, &next, REVISION + 1)
        .await
        .unwrap();
    assert!(matches!(
        store.require_current(trust, &release).await,
        Err(DurableError::Fenced)
    ));
    assert!(matches!(
        install(&store, trust, &key, &snapshot, REVISION).await,
        Err(DurableError::Conflict)
    ));
}

#[tokio::test]
async fn concurrent_publishers_choose_one_digest_and_one_authority() {
    let (db, key, trust) = setup().await;
    let first = publish().await;
    let second = SchemaRegistry::default()
        .deployment_snapshot(SCOPE, REVISION)
        .unwrap();
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (left, right) = tokio::join!(
        install(&store, trust, &key, &first, REVISION),
        install(&store, trust, &key, &second, REVISION)
    );
    let winner = match (left, right) {
        (Ok(w), Err(DurableError::Conflict)) | (Err(DurableError::Conflict), Ok(w)) => w,
        _ => panic!("expected exactly one committed digest"),
    };
    assert_eq!(
        store
            .restore(trust, SchemeSchema::compile_descriptor)
            .await
            .unwrap()
            .0,
        winner
    );
    let key2 = issuer(2).1.public_key;
    let (a, b) = tokio::join!(
        store.revise_authority(1, Some(key2)),
        store.revise_authority(1, None)
    );
    assert!(matches!(
        (a, b),
        (Ok(2), Err(DurableError::Conflict)) | (Err(DurableError::Conflict), Ok(2))
    ));
    assert!(store
        .restore(trust, SchemeSchema::compile_descriptor)
        .await
        .is_err());
}

#[tokio::test]
async fn revocation_and_regrant_do_not_reset_the_revision_floor() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let first = install(&store, trust, &key, &snapshot, REVISION)
        .await
        .unwrap();
    assert_eq!(store.revise_authority(1, None).await.unwrap(), 2);
    assert_eq!(store.authority().await.unwrap(), Some((2, None)));
    assert!(store.require_current(trust, &first).await.is_err());
    assert_eq!(
        store
            .revise_authority(2, Some(trust.public_key))
            .await
            .unwrap(),
        3
    );
    let renewed = SchemaTrust {
        epoch: 3,
        minimum_revision: 1,
        ..trust
    };
    assert!(store
        .restore(renewed, SchemeSchema::compile_descriptor)
        .await
        .is_err());
    assert!(install(&store, trust, &key, &snapshot, REVISION)
        .await
        .is_err());
    let old = SchemaRegistry::default()
        .deployment_snapshot(SCOPE, 1)
        .unwrap();
    assert!(install(&store, renewed, &key, &old, 1).await.is_err());
    let replacement = install(&store, renewed, &key, &snapshot, REVISION)
        .await
        .unwrap();
    assert_eq!(
        store
            .restore(renewed, SchemeSchema::compile_descriptor)
            .await
            .unwrap()
            .0,
        replacement
    );
    let (next, rotated) = issuer(4);
    store
        .revise_authority(3, Some(rotated.public_key))
        .await
        .unwrap();
    assert!(install(&store, rotated, &key, &snapshot, REVISION)
        .await
        .is_err());
    install(&store, rotated, &next, &snapshot, REVISION)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revocation_during_compilation_fences_both_install_and_restore() {
    for reading in [false, true] {
        let (db, key, trust) = setup().await;
        let snapshot = publish().await;
        let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
        let release = store.release(1, REVISION, snapshot.digest());
        let mut changed = false;
        let compiler = |descriptor: &SchemaDescriptor| {
            if !changed {
                changed = true;
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        tokio::time::timeout(
                            Duration::from_secs(5),
                            store.revise_authority(1, None),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    })
                });
            }
            SchemeSchema::compile_descriptor(descriptor)
        };
        let result = if reading {
            install(&store, trust, &key, &snapshot, REVISION)
                .await
                .unwrap();
            store.restore(trust, compiler).await.map(|_| ())
        } else {
            store
                .install(
                    trust,
                    &release,
                    &sign(&key, &release),
                    snapshot.as_bytes(),
                    compiler,
                )
                .await
        };
        assert!(changed);
        assert!(matches!(result, Err(DurableError::Fenced)));
        let count: i64 = sqlx::query_scalar(
            "select count(*) from orchestration_schema_deployments where application_id=$1",
        )
        .bind(&release.application)
        .fetch_one(db.pool())
        .await
        .unwrap();
        assert_eq!(count, i64::from(reading));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_revision_during_compilation_fences_old_read() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let next = SchemaRegistry::default()
        .deployment_snapshot(SCOPE, REVISION + 1)
        .unwrap();
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    install(&store, trust, &key, &snapshot, REVISION)
        .await
        .unwrap();
    let mut changed = false;
    let result = store
        .restore(trust, |descriptor| {
            if !changed {
                changed = true;
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        tokio::time::timeout(
                            Duration::from_secs(5),
                            install(&store, trust, &key, &next, REVISION + 1),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    })
                });
            }
            SchemeSchema::compile_descriptor(descriptor)
        })
        .await;
    assert!(changed);
    assert!(matches!(result, Err(DurableError::Fenced)));
    assert_eq!(
        store
            .restore(trust, SchemeSchema::compile_descriptor)
            .await
            .unwrap()
            .0
            .revision,
        REVISION + 1
    );
}

#[tokio::test]
async fn damaged_snapshot_or_signature_never_reaches_the_scheme_compiler() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    for damage in [
        "update orchestration_schema_deployments set snapshot = substring(snapshot from 2) where application_id=$1",
        "update orchestration_schema_deployments set signature = repeat('x',64)::bytea where application_id=$1",
    ] {
        install(&store,trust,&key,&snapshot,REVISION).await.unwrap();
        assert_eq!(sqlx::query(damage).bind(&db.namespace().application_id)
            .execute(db.pool()).await.unwrap().rows_affected(),1);
        let result=store.restore(trust, |_|panic!("damaged data reached compiler")).await;
        assert!(matches!(result, Err(DurableError::Conflict)));
    }
}

#[tokio::test]
async fn signed_release_is_bound_to_every_namespace_component_and_scope() {
    let (db, key, trust) = setup().await;
    let snapshot = publish().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let original = install(&store, trust, &key, &snapshot, REVISION)
        .await
        .unwrap();
    let signature = sign(&key, &original);
    for index in 0..4 {
        let mut ns = db.namespace().clone();
        let scope = match index {
            0 => {
                ns.application_id.push('b');
                SCOPE
            }
            1 => {
                ns.runtime_id.push('b');
                SCOPE
            }
            2 => {
                ns.tenant_id.push('b');
                SCOPE
            }
            _ => "other",
        };
        let other = PostgresAtomicDurableStore::new(db.pool().clone(), ns);
        let target = PostgresSchemaDeployments::new(&other, scope).unwrap();
        target
            .revise_authority(0, Some(trust.public_key))
            .await
            .unwrap();
        let substituted = target.release(trust.epoch, REVISION, snapshot.digest());
        assert!(matches!(
            target
                .install(
                    trust,
                    &substituted,
                    &signature,
                    snapshot.as_bytes(),
                    |_| panic!("cross-namespace release reached compiler")
                )
                .await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            target
                .restore(trust, SchemeSchema::compile_descriptor)
                .await,
            Err(DurableError::Fenced)
        ));
    }
}
