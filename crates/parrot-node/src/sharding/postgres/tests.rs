// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use sqlx::{postgres::PgConnectOptions, PgPool};

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust to prepare an isolated PostgreSQL database"]
async fn host_transactions() -> Result<(), Error> {
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").expect("isolated gate fixture");
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .database("postgres")
            .username("postgres"),
    )
    .await?;
    let activation = Activation {
        key: "rust-entity".into(),
        family: "family".into(),
        group: "src".into(),
        resource: "bucket-a".into(),
        ticket: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
    };
    let route = Route {
        tenant: "tenant",
        application: "app",
        unit: b"key",
        version: 8,
        layout: 3,
    };
    let op = Operations {
        activation: &activation,
        route,
        key: b"rust-entity",
    };
    let gate = PostgresRoutingGate::new(
        pool.clone(),
        RoutingGateKey::new("tenant", "app", "family", b"key".to_vec()).unwrap(),
    );
    let other = Operations {
        activation: &activation,
        route: Route {
            tenant: "other",
            ..route
        },
        key: b"rust-entity",
    };
    let request = || Submission {
        caller: "caller",
        operation: "one",
        canonical_input: b"v1:input",
        deadline_ms: i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
            + 60000,
        max_items: 2,
        max_bytes: 1024,
    };
    let mut tx = pool.begin().await?;
    gate.require_route_tx(
        &mut tx,
        route.version,
        route.layout,
        &activation.group,
        &activation.resource,
        activation.ticket,
    )
    .await
    .map_err(|error| Error::Protocol(error.to_string()))?;
    assert!(matches!(
        op.accept(&mut tx, request()).await?,
        Admission::Inserted(_)
    ));
    tx.rollback().await?;
    let mut tx = pool.begin().await?;
    assert!(op.lookup(&mut tx, "caller", "one").await?.is_none());
    assert!(matches!(
        op.accept(&mut tx, request()).await?,
        Admission::Inserted(Receipt {
            sequence: 1,
            status: Status::Pending,
            ..
        })
    ));
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    let Next::Compute(claim) = op.claim(&mut tx, 30000).await? else {
        panic!("missing claim")
    };
    assert_eq!(claim.input, b"v1:input");
    assert_eq!(claim.revision, 0);
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    assert!(matches!(op.claim(&mut tx, 30000).await?, Next::EmptyOrBusy));
    assert!(other.lookup(&mut tx, "caller", "one").await?.is_none());
    assert!(other
        .complete(&mut tx, &claim, b"wrong", b"wrong")
        .await
        .is_err());
    assert_eq!(op.complete(&mut tx, &claim, b"state", b"ok").await?, 1);
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    let Admission::Replay(r) = op.accept(&mut tx, request()).await? else {
        panic!("missing replay")
    };
    assert_eq!(r.result.as_deref(), Some(b"ok".as_slice()));
    assert_eq!(r.status, Status::Completed);
    assert_eq!(op.lookup(&mut tx, "caller", "one").await?, Some(r));
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    op.accept(
        &mut tx,
        Submission {
            operation: "two",
            ..request()
        },
    )
    .await?;
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    let Next::Compute(next) = op.claim(&mut tx, 30000).await? else {
        panic!("missing effect claim")
    };
    assert_eq!(next.snapshot.as_deref(), Some(b"state".as_slice()));
    tx.commit().await?;
    let one = Uuid::new_v4();
    let two = Uuid::new_v4();
    let batch = [
        Effect {
            id: one,
            target: "a",
            payload: b"\x00a\xff",
        },
        Effect {
            id: two,
            target: "b",
            payload: b"b",
        },
    ];
    let mut tx = pool.begin().await?;
    assert_eq!(
        op.stage_effects(
            &mut tx,
            &next,
            b"intent",
            EffectBatch {
                items: &batch,
                max_items: 2,
                max_bytes: 6
            }
        )
        .await?,
        2
    );
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    let Dispatch::Send {
        id,
        epoch,
        target,
        payload,
        valid_until_ms,
    } = op.claim_effect(&mut tx, 30000).await?
    else {
        panic!("no effect")
    };
    tx.commit().await?;
    assert_eq!(
        (id, epoch, target, payload),
        (one, 1, "a".into(), b"\x00a\xff".to_vec())
    );
    assert!(valid_until_ms > 0);
    let mut tx = pool.begin().await?;
    assert_eq!(
        op.ack_effect(&mut tx, one, 1, b"receipt").await?,
        Status::AwaitingEffect
    );
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    assert!(matches!(op.claim_effect(&mut tx,1).await?,Dispatch::Send{id,..} if id==two));
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_sleep(0.01)")
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        op.claim_effect(&mut tx, 30000).await?,
        Dispatch::Unknown { id: two, epoch: 1 }
    );
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    assert_eq!(
        op.reconcile_effect(&mut tx, two, 1, b"confirmed").await?,
        Status::Completed
    );
    tx.commit().await?;
    let mut tx = pool.begin().await?;
    assert_eq!(
        op.lookup(&mut tx, "caller", "two").await?.unwrap().result,
        Some(b"confirmed".to_vec())
    );
    tx.commit().await?;
    let durable = || Submission {
        operation: "durable",
        ..request()
    };
    for (input, reason) in [
        (
            Submission {
                deadline_ms: 0,
                ..durable()
            },
            Rejection::Expired,
        ),
        (
            Submission {
                max_bytes: 1,
                ..durable()
            },
            Rejection::Capacity,
        ),
        (
            Submission {
                max_items: 0,
                ..durable()
            },
            Rejection::Invalid,
        ),
    ] {
        assert_eq!(
            op.accept_and_commit(&pool, input).await,
            Err(AdmissionFailure::Rejected(reason))
        );
    }
    assert_eq!(
        other.accept_and_commit(&pool, durable()).await,
        Err(AdmissionFailure::Rejected(Rejection::Precondition))
    );
    let Ok(DurableAdmission::Accepted(first)) = op.accept_and_commit(&pool, durable()).await else {
        panic!("expected committed receipt")
    };
    assert_eq!(
        op.accept_and_commit(&pool, durable()).await,
        Ok(DurableAdmission::Replay(first))
    );
    assert_eq!(
        op.accept_and_commit(
            &pool,
            Submission {
                canonical_input: b"changed",
                ..durable()
            }
        )
        .await,
        Err(AdmissionFailure::Rejected(Rejection::Conflict))
    );
    pool.close().await;
    assert_eq!(
        op.accept_and_commit(&pool, durable()).await,
        Err(AdmissionFailure::Rejected(Rejection::Unavailable))
    );
    Ok(())
}
