use super::*;
use parrot_decision_runtime::postgres_policy::*;
use ring::signature::{Ed25519KeyPair, KeyPair};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::{collections::BTreeMap, sync::Arc};
use PolicyStoreError::*;
#[path = "archive.rs"]
mod archive;
#[path = "shared_cache.rs"]
mod shared_cache;

fn facts(tenant: &str, id: &str, value: i64) -> FactSnapshot {
    FactSnapshot::new(
        id,
        tenant,
        1,
        7,
        BTreeMap::from([("rank".into(), V::Integer(value))]),
        BTreeMap::from([("rank".into(), "crm:42".into())]),
    )
    .unwrap()
}
fn input(t: &str, value: i64) -> DecisionInput {
    DefaultInputAdapter
        .adapt(
            rank(V::Integer(value)),
            rules("1").input_schema,
            InputAdaptationContext {
                tenant_id: t.into(),
                source: "crm".into(),
                request_id: "order".into(),
                logical_time: 9,
            },
        )
        .unwrap()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn snapshot_collision_and_run_admission_are_one_transaction() {
    let (pool, t, db) = setup().await;
    publish(&db, &plan(1, "1", "2", 100)).await;
    let other = store(&pool, &t, 11);
    let (left, right) = (facts(&t, "left", 1), facts(&t, "right", 2));
    let (a, b) = (input(&t, 1), input(&t, 2));
    let (x, y) = tokio::join!(
        db.admit_with_facts("same", &a, &left),
        other.admit_with_facts("same", &b, &right)
    );
    let (winner, loser) = match (x, y) {
        (Ok(run), Err(Invalid | Conflict)) => (run, right),
        (Err(Invalid | Conflict), Ok(run)) => (run, left),
        _ => panic!("expected one admitted run and one rejected binding"),
    };
    assert_eq!(db.fact_snapshot(&loser.snapshot_id).await.unwrap(), None);
    let restored = other.recover_with_facts("same").await.unwrap();
    assert_eq!(restored.input(), winner.input());
    assert_eq!(restored.snapshot(), winner.snapshot());
    assert_eq!(restored.event(), winner.event());
    assert_eq!(restored.cache_key().unwrap(), winner.cache_key().unwrap());
    assert_eq!(restored.evaluate(), winner.evaluate());
    let conflicting = facts(&t, &winner.snapshot().snapshot_id, 33);
    assert!(matches!(
        other.admit_with_facts("unbound", &a, &conflicting).await,
        Err(Conflict)
    ));
    assert!(matches!(other.recover("unbound").await, Err(Missing)));
    assert!(matches!(other.admit("same").await, Err(Invalid)));
    assert!(matches!(other.recover("same").await, Err(Invalid)));
    let mut different = winner.input().clone();
    different.context.request_id = "alternate".into();
    assert!(other
        .admit_with_facts("same", &different, winner.snapshot())
        .await
        .is_err());
    other
        .admit_with_facts("same", winner.input(), winner.snapshot())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn snapshot_isolation_tampering_and_old_run_downgrade() {
    let (pool, t, db) = setup().await;
    publish(&db, &plan(1, "1", "2", 0)).await;
    let snap = facts(&t, "s", 1);
    let mut bad = input(&t, 1);
    bad.context.logical_time = 6;
    assert!(matches!(
        db.admit_with_facts("future", &bad, &snap).await,
        Err(Invalid)
    ));
    assert!(db.fact_snapshot("s").await.unwrap().is_none());
    let i = input(&t, 1);
    assert!(db
        .admit_with_facts("a", &i, &facts("alien", "s", 1))
        .await
        .is_err());
    assert!(db
        .admit_with_facts("a", &input("alien", 1), &snap)
        .await
        .is_err());
    db.admit("legacy").await.unwrap();
    assert!(db.admit_with_facts("legacy", &i, &snap).await.is_err());
    db.admit_with_facts("a", &i, &snap).await.unwrap();
    let alien = store(&pool, &format!("{t}-other"), 11);
    assert!(alien.fact_snapshot("s").await.unwrap().is_none());
    sqlx::query("update decision_fact_snapshots set body='broken' where tenant=$1")
        .bind(&t)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(db.fact_snapshot("s").await, Err(Invalid)));
    assert!(matches!(db.recover_with_facts("a").await, Err(Invalid)));
    assert!(matches!(
        db.admit_with_facts("a", &i, &snap).await,
        Err(Invalid)
    ));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn independent_process_restores_exact_input_snapshot_and_policy() {
    if let Ok(t) = std::env::var("PARROT_FACT_TEST_TENANT") {
        let pool = pool().await;
        let worker = store(&pool, &t, 11);
        let run = worker.recover_with_facts("order").await.unwrap();
        assert_eq!(run.event().revision, 1);
        assert_eq!(run.input(), &input(&t, 1));
        assert_eq!(run.snapshot(), &facts(&t, "snap", 1));
        assert_eq!(run.evaluate().unwrap(), example("2").expected);
        worker
            .admit_with_facts("fresh", run.input(), run.snapshot())
            .await
            .unwrap();
        return;
    }
    let (_, t, db) = setup().await;
    publish(&db, &plan(1, "1", "2", 100)).await;
    let first = db
        .admit_with_facts("order", &input(&t, 1), &facts(&t, "snap", 1))
        .await
        .unwrap();
    publish(&db, &plan(2, "1", "2", 0)).await;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "postgres::independent_process_restores_exact_input_snapshot_and_policy",
        ])
        .env("PARROT_FACT_TEST_TENANT", &t)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let fresh = db.recover_with_facts("fresh").await.unwrap();
    assert_eq!(fresh.event().selection.version, "1");
    assert_eq!(fresh.snapshot(), first.snapshot());
    assert_ne!(fresh.cache_key().unwrap(), first.cache_key().unwrap());
}

fn key(seed: u8) -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap()
}
fn store(pool: &PgPool, tenant: &str, seed: u8) -> PostgresPolicyStore {
    let keys = BTreeMap::from([(
        "publisher".into(),
        key(seed).public_key().as_ref().try_into().unwrap(),
    )]);
    PostgresPolicyStore::new(
        pool.clone(),
        tenant,
        "app",
        "risk",
        keys,
        Arc::new(SchemaRegistry::default()),
    )
    .unwrap()
}
fn sign(db: &PostgresPolicyStore, plan: &PolicyDeployment) -> Vec<u8> {
    key(11)
        .sign(&db.signing_bytes(plan).unwrap())
        .as_ref()
        .to_vec()
}
fn package(version: &str) -> PolicyPackage {
    PolicyPackage {
        rules: rules(version),
        strategy: ConflictStrategy::FirstMatch,
        examples: vec![example(version)],
    }
}
fn plan(revision: i64, active: &str, candidate: &str, percentage: u8) -> PolicyDeployment {
    let mut rollout = rollout(candidate);
    rollout.target = RolloutTarget::Percentage(percentage);
    let versions = BTreeMap::from([
        (
            candidate.into(),
            package(candidate).bind(PolicyStatus::Canary).unwrap(),
        ),
        (
            active.into(),
            package(active).bind(PolicyStatus::Active).unwrap(),
        ),
    ]);
    PolicyDeployment {
        revision,
        change_id: format!("change-{revision}"),
        author: "tester".into(),
        key_id: "publisher".into(),
        versions,
        rollout,
        disabled: false,
    }
}
async fn pool() -> PgPool {
    PgPoolOptions::new()
        .max_connections(6)
        .connect(&std::env::var("PARROT_ORCHESTRATION_DATABASE_URL").unwrap())
        .await
        .unwrap()
}
async fn setup() -> (PgPool, String, PostgresPolicyStore) {
    let pool = pool().await;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock(5490091)")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::raw_sql(POLICY_SCHEMA)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let tenant: String = sqlx::query_scalar("select gen_random_uuid()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let db = store(&pool, &tenant, 11);
    (pool, tenant, db)
}
async fn publish(db: &PostgresPolicyStore, p: &PolicyDeployment) {
    db.publish(p, &sign(db, p), &[package("1"), package("2")])
        .await
        .unwrap();
}
fn scope(t: &str) -> String {
    serde_json::to_string(&(t, "app", "risk")).unwrap()
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn promotion_rollback_kill_and_new_process_recovery() {
    if let Ok(t) = std::env::var("PARROT_POLICY_TEST_TENANT") {
        let pool = pool().await;
        let db = store(&pool, &t, 11);
        let old = db.recover("fixed").await.unwrap();
        assert_eq!(old.event.revision, 1);
        assert_eq!(old.event.selection.version, "2");
        assert_eq!(
            old.policy.evaluate(&example("2").input).unwrap(),
            example("2").expected
        );
        let _executor = old.executor();
        assert_eq!(db.admit("new").await.unwrap().event.selection.version, "1");
        return;
    }
    let (pool, t, db) = setup().await;
    let p = plan(1, "1", "2", 100);
    publish(&db, &p).await;
    let fixed = db.admit("fixed").await.unwrap();
    assert_eq!(fixed.event.selection.version, "2");
    let mut second = plan(2, "2", "1", 0);
    second.versions.get_mut("1").unwrap().status = PolicyStatus::Retired;
    second.rollout = rollout("2");
    publish(&db, &second).await;
    assert_eq!(
        db.admit("promoted").await.unwrap().event.selection.version,
        "2"
    );
    let rollback = plan(3, "1", "2", 0);
    publish(&db, &rollback).await;
    assert_eq!(db.admit("fixed").await.unwrap().event, fixed.event);
    assert!(matches!(db.recover("missing").await, Err(Missing)));
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "postgres::promotion_rollback_kill_and_new_process_recovery",
        ])
        .env("PARROT_POLICY_TEST_TENANT", &t)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(db.recover("new").await.unwrap().event.revision, 3);
    let mut off = plan(4, "1", "2", 0);
    off.disabled = true;
    db.publish(&off, &sign(&db, &off), &[]).await.unwrap();
    let second_worker = store(&pool, &t, 11);
    assert!(matches!(
        second_worker.admit("blocked").await,
        Err(Disabled)
    ));
    assert!(matches!(
        second_worker.recover("fixed").await,
        Err(Disabled)
    ));
    publish(&db, &plan(5, "1", "2", 0)).await;
    assert_eq!(
        second_worker.recover("fixed").await.unwrap().event,
        fixed.event
    );
    assert!(matches!(db.recover("blocked").await, Err(Missing)));
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn concurrent_publish_and_duplicate_admission() {
    let (pool, t, db) = setup().await;
    let a = plan(1, "1", "2", 25);
    let b = plan(1, "2", "1", 75);
    let packages = [package("1"), package("2")];
    let (sa, sb) = (sign(&db, &a), sign(&db, &b));
    let other = store(&pool, &t, 11);
    let (x, y) = tokio::join!(
        db.publish(&a, &sa, &packages),
        other.publish(&b, &sb, &packages)
    );
    assert!(matches!(
        (&x, &y),
        (Ok(()), Err(Conflict)) | (Err(Conflict), Ok(()))
    ));
    let winner = if x.is_ok() { a } else { b };
    db.publish(&winner, &sign(&db, &winner), &[]).await.unwrap();
    let mut jobs = Vec::new();
    for _ in 0..12 {
        let w = store(&pool, &t, 11);
        jobs.push(tokio::spawn(
            async move { w.admit("once").await.unwrap().event },
        ));
    }
    let first = jobs.pop().unwrap().await.unwrap();
    for job in jobs {
        assert_eq!(job.await.unwrap(), first);
    }
    let n: i64 = sqlx::query_scalar("select count(*) from decision_policy_selected where scope=$1")
        .bind(scope(&t))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 1);
    let gap = plan(3, "1", "2", 0);
    assert!(matches!(
        db.publish(&gap, &sign(&db, &gap), &[]).await,
        Err(Conflict)
    ));
    let mut reused = plan(2, "1", "2", 100);
    reused.change_id = winner.change_id;
    assert!(matches!(
        db.publish(&reused, &sign(&db, &reused), &[]).await,
        Err(Conflict)
    ));
    assert_eq!(db.current().await.unwrap().revision, 1);
}

#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn scope_signature_revocation_examples_and_version_immutability() {
    let (pool, t, db) = setup().await;
    let mut p = plan(1, "1", "2", 50);
    let signed = sign(&db, &p);
    let other = store(&pool, "other-tenant", 11);
    assert!(matches!(
        other.publish(&p, &signed, &[]).await,
        Err(Untrusted)
    ));
    p.disabled = true;
    assert!(matches!(db.publish(&p, &signed, &[]).await, Err(Untrusted)));
    p.disabled = false;
    let mut bad = package("2");
    bad.examples[0].expected.output = V::Null;
    p.versions
        .insert("2".into(), bad.bind(PolicyStatus::Canary).unwrap());
    assert!(matches!(
        db.publish(&p, &sign(&db, &p), &[package("1"), bad]).await,
        Err(Invalid)
    ));
    assert!(matches!(db.current().await, Err(Missing)));
    publish(&db, &plan(1, "1", "2", 50)).await;
    assert!(matches!(
        store(&pool, &t, 12).admit("bad-key").await,
        Err(Untrusted)
    ));
    let mut change = plan(2, "1", "2", 100);
    let mut modified = package("2");
    modified.rules.default_output = V::Null;
    change
        .versions
        .insert("2".into(), modified.bind(PolicyStatus::Active).unwrap());
    assert!(db.signing_bytes(&change).is_err());
    change.versions.get_mut("2").unwrap().status = PolicyStatus::Canary;
    assert!(matches!(
        db.publish(&change, &sign(&db, &change), &[modified]).await,
        Err(Invalid)
    ));
    assert_eq!(db.current().await.unwrap().revision, 1);
}
#[tokio::test]
#[ignore = "requires PostgreSQL"]
async fn corrupted_exposure_and_package_never_fall_back() {
    let (pool, t, db) = setup().await;
    publish(&db, &plan(1, "1", "2", 100)).await;
    db.admit("once").await.unwrap();
    sqlx::query("update decision_policy_selected set body='broken' where scope=$1")
        .bind(scope(&t))
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(db.recover("once").await, Err(Invalid)));
    assert!(matches!(db.admit("once").await, Err(Invalid)));
    sqlx::query("update decision_policy_packages set body='broken' where scope=$1 and version='2'")
        .bind(scope(&t))
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(db.admit("different").await, Err(Invalid)));
    assert!(matches!(db.recover("different").await, Err(Missing)));
    let mut off = plan(2, "1", "2", 0);
    off.disabled = true;
    assert!(matches!(
        db.publish(&off, &sign(&db, &off), &[]).await,
        Err(Invalid)
    ));
    off.rollout.target = RolloutTarget::Percentage(100);
    db.publish(&off, &sign(&db, &off), &[]).await.unwrap();
    assert!(matches!(db.admit("after-stop").await, Err(Disabled)));
    let on = plan(3, "1", "2", 100);
    assert!(matches!(
        db.publish(&on, &sign(&db, &on), &[]).await,
        Err(Invalid)
    ));
    assert!(db.current().await.unwrap().disabled);
}
