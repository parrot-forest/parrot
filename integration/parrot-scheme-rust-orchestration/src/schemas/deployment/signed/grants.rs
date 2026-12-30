use super::*;

pub(super) fn root() -> (Ed25519KeyPair, SchemaTrustRoot) {
    let (admin, key) = issuer(1);
    (
        admin,
        SchemaTrustRoot {
            public_key: key.public_key,
            minimum_epoch: 1,
            minimum_revision: REVISION,
        },
    )
}

fn decision(
    store: &PostgresSchemaDeployments<'_>,
    epoch: u64,
    key: Option<[u8; 32]>,
) -> SchemaAuthorityGrant {
    let r = store.release(epoch, REVISION, [0; 32]);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    SchemaAuthorityGrant {
        application: r.application,
        runtime: r.runtime,
        tenant: r.tenant,
        scope: r.scope,
        epoch,
        issuer: key,
        minimum_revision: REVISION,
        valid_from_ms: now - 60_000,
        valid_until_ms: now + 600_000,
    }
}

async fn issue(
    store: &PostgresSchemaDeployments<'_>,
    admin: &Ed25519KeyPair,
    root: SchemaTrustRoot,
    grant: &SchemaAuthorityGrant,
) -> Result<(), DurableError> {
    let signature = admin.sign(&grant.signing_bytes()?);
    store.publish_grant(root, grant, signature.as_ref()).await
}

pub(super) async fn publish(
    store: &PostgresSchemaDeployments<'_>,
    admin: &Ed25519KeyPair,
    root: SchemaTrustRoot,
    epoch: u64,
    key: Option<[u8; 32]>,
) {
    let grant = decision(store, epoch, key);
    issue(store, admin, root, &grant).await.unwrap();
    assert_eq!(store.verified_grant(root).await.unwrap(), grant);
}

#[tokio::test]
async fn regular_renewal_cannot_replace_the_signing_root() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, pinned) = root();
    let (other, foreign) = root();
    let (_, key) = issuer(1);
    publish(&store, &admin, pinned, 1, Some(key.public_key)).await;
    let next = decision(&store, 2, None);
    assert!(
        issue(&store, &other, foreign, &next).await.is_err(),
        "unexpected root substitution"
    );
    assert_eq!(store.verified_grant(pinned).await.unwrap().epoch, 1);
    issue(&store, &admin, pinned, &next).await.unwrap();
}

pub(super) async fn rotate(
    store: &PostgresSchemaDeployments<'_>,
    current: (&Ed25519KeyPair, SchemaTrustRoot),
    next: (&Ed25519KeyPair, SchemaTrustRoot),
    key: [u8; 32],
) -> Result<(), DurableError> {
    let grant = decision(store, next.1.minimum_epoch, Some(key));
    let consent = current.0.sign(&grant.rotation_bytes(current.1, next.1)?);
    let signature = next.0.sign(&grant.signing_bytes()?);
    store
        .rotate_root(
            current.1,
            next.1,
            &grant,
            consent.as_ref(),
            signature.as_ref(),
        )
        .await
}

#[tokio::test]
async fn both_signatures_must_authorize_the_same_grant() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, pinned) = root();
    let (next_key, mut next) = root();
    next.minimum_epoch = 2;
    let (_, publisher) = issuer(1);
    let grant = decision(&store, 2, Some(publisher.public_key));
    let consent = admin.sign(&grant.rotation_bytes(pinned, next).unwrap());
    let signature = next_key.sign(&grant.signing_bytes().unwrap());
    let apply = |consent: Vec<u8>, signature: Vec<u8>| {
        let store = &store;
        let grant = &grant;
        async move {
            store
                .rotate_root(pinned, next, grant, &consent, &signature)
                .await
        }
    };
    let ok = || apply(consent.as_ref().to_vec(), signature.as_ref().to_vec());
    assert!(ok().await.is_err());
    publish(&store, &admin, pinned, 1, Some(publisher.public_key)).await;
    assert!(apply(vec![0; 64], signature.as_ref().to_vec())
        .await
        .is_err());
    assert!(apply(consent.as_ref().to_vec(), vec![0; 64]).await.is_err());
    let mut altered = grant.clone();
    altered.valid_until_ms += 1;
    let proof = next_key.sign(&altered.signing_bytes().unwrap());
    assert!(store
        .rotate_root(pinned, next, &altered, consent.as_ref(), proof.as_ref())
        .await
        .is_err());
    let downgrade = SchemaTrustRoot {
        minimum_revision: REVISION - 1,
        ..next
    };
    assert!(grant.rotation_bytes(pinned, downgrade).is_err());
    assert_eq!(store.verified_grant(pinned).await.unwrap().epoch, 1);
    ok().await.unwrap();
    assert!(ok().await.is_err());
    assert!(store.verified_grant(pinned).await.is_err());
    assert_eq!(store.verified_grant(next).await.unwrap(), grant);
    let revoke = decision(&store, 3, None);
    assert!(issue(&store, &admin, pinned, &revoke).await.is_err());
    issue(&store, &next_key, next, &revoke).await.unwrap();
}

#[tokio::test]
async fn simultaneous_root_transitions_have_one_winner() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, pinned) = root();
    let (ka, mut a) = root();
    let (kb, mut b) = root();
    a.minimum_epoch = 2;
    b.minimum_epoch = 2;
    let (_, publisher) = issuer(1);
    publish(&store, &admin, pinned, 1, Some(publisher.public_key)).await;
    let (left, right) = tokio::join!(
        rotate(&store, (&admin, pinned), (&ka, a), publisher.public_key),
        rotate(&store, (&admin, pinned), (&kb, b), publisher.public_key)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    assert_eq!(store.publisher_trust(a).await.is_ok(), left.is_ok());
    assert_eq!(store.publisher_trust(b).await.is_ok(), right.is_ok());
    assert!(store.publisher_trust(pinned).await.is_err());
}

#[tokio::test]
async fn expiry_denies_reads_but_does_not_release_the_root_pin() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, pinned) = root();
    let (other, foreign) = root();
    let (_, publisher) = issuer(1);
    publish(&store, &admin, pinned, 1, Some(publisher.public_key)).await;
    let mut historical = store.verified_grant(pinned).await.unwrap();
    historical.valid_from_ms = 1;
    historical.valid_until_ms = 2;
    let signature = admin.sign(&historical.signing_bytes().unwrap());
    sqlx::query("update orchestration_schema_grants set valid_from_ms=1,valid_until_ms=2,signature=$1 where application_id=$2")
        .bind(signature.as_ref()).bind(&db.namespace().application_id).execute(db.pool()).await.unwrap();
    assert!(matches!(
        store.publisher_trust(pinned).await,
        Err(DurableError::Fenced)
    ));
    let renewal = decision(&store, 2, Some(publisher.public_key));
    assert!(issue(&store, &other, foreign, &renewal).await.is_err());
    issue(&store, &admin, pinned, &renewal).await.unwrap();
    assert_eq!(store.verified_grant(pinned).await.unwrap(), renewal);
}

#[tokio::test]
async fn rejected_decisions_cannot_change_either_head() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, root) = root();
    let (_, key) = issuer(1);
    let first = decision(&store, 1, Some(key.public_key));
    let mut altered = first.clone();
    altered.tenant = "other".into();
    assert!(issue(&store, &admin, root, &altered).await.is_err());
    let mut expired = first.clone();
    expired.valid_until_ms = expired.valid_from_ms + 1;
    let mut future = first.clone();
    future.valid_from_ms = future.valid_until_ms - 1;
    for grant in [expired, future] {
        assert!(matches!(
            issue(&store, &admin, root, &grant).await,
            Err(DurableError::Fenced)
        ));
    }
    let (other, _) = issuer(1);
    assert!(issue(&store, &other, root, &first).await.is_err());
    assert!(store.authority().await.unwrap().is_none());
    issue(&store, &admin, root, &first).await.unwrap();
    let mut rollback = decision(&store, 2, None);
    rollback.minimum_revision -= 1;
    assert!(issue(&store, &admin, root, &rollback).await.is_err());
    assert_eq!(store.verified_grant(root).await.unwrap(), first);
    assert_eq!(store.authority().await.unwrap(), Some((1, first.issuer)));
    assert!(store
        .verified_grant(SchemaTrustRoot {
            minimum_epoch: 2,
            ..root
        })
        .await
        .is_err());
}

#[tokio::test]
async fn concurrent_decisions_have_one_winner_and_legacy_writes_fail_closed() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, root) = root();
    let (_, key) = issuer(1);
    let a = decision(&store, 1, Some(key.public_key));
    let b = decision(&store, 1, None);
    let (left, right) = tokio::join!(
        issue(&store, &admin, root, &a),
        issue(&store, &admin, root, &b)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let winner = if left.is_ok() { a } else { b };
    assert_eq!(store.verified_grant(root).await.unwrap(), winner);
    assert!(issue(&store, &admin, root, &winner).await.is_err());
    store
        .revise_authority(1, Some(key.public_key))
        .await
        .unwrap();
    assert!(matches!(
        store.publisher_trust(root).await,
        Err(DurableError::Fenced)
    ));
}

#[tokio::test]
async fn cached_release_requires_current_signed_grant() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, root) = root();
    let (signer, key) = issuer(1);
    publish(&store, &admin, root, 1, Some(key.public_key)).await;
    let trust = store.publisher_trust(root).await.unwrap();
    let release = install(&store, trust, &signer, &super::publish().await, REVISION)
        .await
        .unwrap();
    store.require_authorized(root, &release).await.unwrap();
    let higher = SchemaTrustRoot {
        minimum_revision: REVISION + 1,
        ..root
    };
    assert!(matches!(
        store.require_authorized(higher, &release).await,
        Err(DurableError::Fenced)
    ));
    publish(&store, &admin, root, 2, None).await;
    assert!(matches!(
        store.require_authorized(root, &release).await,
        Err(DurableError::Fenced)
    ));
    publish(&store, &admin, root, 3, Some(key.public_key)).await;
    assert!(store.require_authorized(root, &release).await.is_err());
    assert!(store
        .restore_authorized(root, |_| panic!("old deployment compiled"))
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_grant_during_compile_rolls_back_the_release() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, root) = root();
    let (signer, key) = issuer(1);
    publish(&store, &admin, root, 1, Some(key.public_key)).await;
    let snapshot = super::publish().await;
    let release = store.release(1, REVISION, snapshot.digest());
    let mut changed = false;
    let result=store.install_authorized(root,&release,&sign(&signer,&release),snapshot.as_bytes(),|descriptor|{
        if !changed {
            changed=true;
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(async {
                sqlx::query("update orchestration_schema_grants set valid_until_ms=valid_until_ms+1 where application_id=$1")
                    .bind(&db.namespace().application_id).execute(db.pool()).await.unwrap();
            }));
        }
        SchemeSchema::compile_descriptor(descriptor)
    }).await;
    assert!(changed);
    assert!(matches!(result, Err(DurableError::Conflict)));
    let count: i64 = sqlx::query_scalar(
        "select count(*) from orchestration_schema_deployments where application_id=$1",
    )
    .bind(&db.namespace().application_id)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn altered_grant_is_rejected_before_compilation() {
    let db = database().await;
    let store = PostgresSchemaDeployments::new(&db, SCOPE).unwrap();
    let (admin, root) = root();
    let (signer, key) = issuer(1);
    publish(&store, &admin, root, 1, Some(key.public_key)).await;
    install(&store, key, &signer, &super::publish().await, REVISION)
        .await
        .unwrap();
    let count=sqlx::query("update orchestration_schema_grants set valid_until_ms=valid_until_ms+1 where application_id=$1")
        .bind(&db.namespace().application_id).execute(db.pool()).await.unwrap().rows_affected();
    assert_eq!(count, 1);
    assert!(matches!(
        store
            .restore_authorized(root, |_| panic!("unverified grant compiled"))
            .await,
        Err(DurableError::Conflict)
    ));
}
