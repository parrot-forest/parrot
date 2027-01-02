// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use crate::sharding::{
    ShardInputReceiptState, ShardInputRecord, ShardInputStore, ShardMigrationSnapshot,
    ShardMigrationSnapshotStore,
};
use sqlx::{postgres::PgConnectOptions, PgPool};
mod handoff;

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust to prepare an isolated PostgreSQL database"]
async fn migration_journal_process_recovery() -> Result<(), Error> {
    use crate::sharding::{
        PartitionLayout, ShardMigrationPhase, ShardMigrationPlan, ShardMigrationStore,
    };
    const CHILD: &str = "PARROT_JOURNAL_WRITER";
    const FAMILY: &str = "migration-process";
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").expect("isolated gate fixture");
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .database("postgres")
            .username("postgres"),
    )
    .await?;
    let store = PostgresShardMigrationStore::new(pool.clone(), "tenant", "app").unwrap();
    if std::env::var_os(CHILD).is_some() {
        let before = store.load(FAMILY).await.unwrap().unwrap();
        let mut after = before.clone();
        assert_eq!(after.advance().unwrap(), ShardMigrationPhase::Drain);
        store.compare_and_save(&before, &after).await.unwrap();
        std::process::exit(42);
    }
    let source = PartitionLayout::partitioned("stable", 4);
    let mut target = source.clone();
    target.revision = 2;
    target.partition_count = 8;
    let a = ShardMigrationPlan::new(FAMILY, source.clone(), target.clone()).unwrap();
    let b = ShardMigrationPlan::new(FAMILY, source.clone(), target.clone()).unwrap();
    let (one, two) = tokio::join!(store.create(&a), store.create(&b));
    assert_ne!(one.is_ok(), two.is_ok());
    let winner = if one.is_ok() { a } else { b };
    assert_eq!(store.load(FAMILY).await.unwrap().unwrap(), winner);
    for (tenant, app) in [("other", "app"), ("tenant", "other")] {
        let other = PostgresShardMigrationStore::new(pool.clone(), tenant, app).unwrap();
        assert!(other.load(FAMILY).await.unwrap().is_none());
    }
    let status = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "sharding::postgres::tests::migration_journal_process_recovery",
        ])
        .env(CHILD, "1")
        .kill_on_drop(true)
        .status()
        .await
        .unwrap();
    assert_eq!(status.code(), Some(42));
    let mut current = store.load(FAMILY).await.unwrap().unwrap();
    assert_eq!(current.phase, ShardMigrationPhase::Drain);
    assert_eq!(current.plan_revision, 1);
    assert!(store.compare_and_save(&winner, &current).await.is_err());
    let mut skipped = current.clone();
    skipped.advance().unwrap();
    skipped.advance().unwrap();
    assert!(store.compare_and_save(&current, &skipped).await.is_err());
    while !current.phase.is_terminal() {
        let mut next = current.clone();
        next.advance().unwrap();
        store.compare_and_save(&current, &next).await.unwrap();
        current = next;
    }
    assert_eq!(current.phase, ShardMigrationPhase::Complete);
    assert!(store.create(&winner).await.is_err());
    let mut reverse = source;
    reverse.revision = 3;
    let back = ShardMigrationPlan::new(FAMILY, target, reverse).unwrap();
    store.create(&back).await.unwrap();
    assert_eq!(store.load(FAMILY).await.unwrap().unwrap(), back);
    Ok(())
}

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust to prepare an isolated PostgreSQL database"]
async fn routing_gate_holds_writer_and_reverses_across_groups() -> Result<(), Error> {
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").expect("isolated gate fixture");
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .database("postgres")
            .username("postgres")
            .application_name("rust-routing-gate"),
    )
    .await?;
    let gate = PostgresRoutingGate::new(
        pool.clone(),
        RoutingGateKey::new("tenant", "app", "route-rust", b"unit".to_vec()).unwrap(),
    );
    assert!(gate.observe().await.unwrap().is_none());
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    // The new Directory's generation can be lower than the old one's.
    for (group, generation, ticket) in [("group-a", 50_i64, a), ("group-b", 1, b)] {
        sqlx::query("SELECT parrot_shard.install($1,'unit',$2::bigint,'host',$3::text::uuid)")
            .bind(group)
            .bind(generation)
            .bind(ticket.to_string())
            .execute(&pool)
            .await?;
    }
    assert_eq!(gate.create_route(1, "group-a", "unit").await.unwrap(), 1);
    assert_eq!(
        gate.observe().await.unwrap().unwrap().phase,
        RoutingGatePhase::Sealed
    );
    assert_eq!(
        gate.activate_route(1, 1, "group-a", "unit", a, 0)
            .await
            .unwrap(),
        2
    );
    let mut writer = pool.begin().await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await?;
    gate.require_route_tx(&mut writer, 2, 1, "group-a", "unit", a)
        .await
        .unwrap();
    let freeze = gate.freeze_route(2);
    tokio::pin!(freeze);
    let blocked = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name='rust-routing-gate' AND $1=ANY(pg_blocking_pids(pid)))"
            ).bind(pid).fetch_one(&pool).await.unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        result = &mut freeze => panic!("freeze overtook the open writer: {result:?}"),
        result = tokio::time::timeout(std::time::Duration::from_secs(5),blocked) => result.unwrap(),
    }
    writer.commit().await?;
    assert_eq!(freeze.await.unwrap(), 3);
    assert_eq!(
        gate.observe().await.unwrap().unwrap().phase,
        RoutingGatePhase::Frozen
    );
    assert!(gate
        .require_route(2, 1, "group-a", "unit", a)
        .await
        .is_err());
    assert_eq!(gate.seal_route(3, 9).await.unwrap(), 4);
    assert!(gate
        .activate_route(4, 2, "group-b", "unit", b, 8)
        .await
        .is_err());
    assert!(gate
        .activate_route(4, 2, "group-b", "unit", a, 9)
        .await
        .is_err());
    assert_eq!(gate.observe().await.unwrap().unwrap().gate_version, 4);
    assert_eq!(
        gate.activate_route(4, 2, "group-b", "unit", b, 9)
            .await
            .unwrap(),
        5
    );
    gate.require_route(5, 2, "group-b", "unit", b)
        .await
        .unwrap();
    assert!(gate.freeze_route(2).await.is_err());
    assert!(gate
        .require_route(5, 2, "group-a", "unit", a)
        .await
        .is_err());
    assert_eq!(gate.freeze_route(5).await.unwrap(), 6);
    assert!(gate.seal_route(6, 8).await.is_err());
    assert_eq!(gate.seal_route(6, 11).await.unwrap(), 7);
    assert!(gate
        .activate_route(7, 1, "group-a", "unit", a, 11)
        .await
        .is_err());
    assert_eq!(
        gate.activate_route(7, 3, "group-a", "unit", a, 11)
            .await
            .unwrap(),
        8
    );
    gate.require_route(8, 3, "group-a", "unit", a)
        .await
        .unwrap();
    assert!(gate
        .require_route(5, 2, "group-b", "unit", b)
        .await
        .is_err());
    let state = gate.observe().await.unwrap().unwrap();
    assert_eq!(
        (
            state.phase,
            state.gate_version,
            state.active_layout,
            state.watermark
        ),
        (RoutingGatePhase::Active, 8, 3, 11)
    );
    pool.close().await;
    Ok(())
}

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
    let input = PostgresShardInputStore::new(
        pool.clone(),
        InputRoute::new(
            "tenant",
            "app",
            "family",
            b"key".to_vec(),
            8,
            3,
            "src",
            "bucket-a",
            activation.ticket,
        )
        .unwrap(),
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let staged = ShardInputRecord::new(
        "family",
        "rust-input-entity",
        "staged-operation",
        3,
        "test/input",
        b"payload".to_vec(),
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let committed = input
        .append(staged.clone())
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;
    assert_eq!(committed.sequence, 1);
    assert_eq!(
        input
            .append(staged.clone())
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?,
        committed
    );
    assert_eq!(
        input
            .pending("family", "rust-input-entity")
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?,
        vec![committed.clone()]
    );
    assert_eq!(
        input
            .lookup("family", "rust-input-entity", "staged-operation")
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?
            .as_ref()
            .map(|receipt| receipt.state),
        Some(ShardInputReceiptState::Pending)
    );
    input
        .ack("family", "rust-input-entity", "staged-operation")
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;
    assert!(input
        .pending("family", "rust-input-entity")
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?
        .is_empty());
    assert_eq!(
        input
            .lookup("family", "rust-input-entity", "staged-operation")
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?
            .as_ref()
            .map(|receipt| receipt.state),
        Some(ShardInputReceiptState::Completed)
    );
    assert_eq!(
        input
            .append(staged)
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?,
        committed
    );
    let mut next = committed.clone();
    next.sequence = 0;
    next.operation_id = "managed-first".into();
    let first = input.append(next.clone()).await.unwrap();
    next.operation_id = "managed-second".into();
    let second = input.append(next).await.unwrap();
    assert!(input.begin_replay(&second).await.is_err());
    let mut different = first.clone();
    different.type_key = "another/input".into();
    assert!(input.begin_replay(&different).await.is_err());
    different.operation_id = "missing".into();
    assert!(input.begin_replay(&different).await.is_err());

    sqlx::query("CREATE TABLE managed_replay_effects (delta bigint)")
        .execute(&pool)
        .await?;
    let mut tx = input.begin_replay(&first).await.unwrap().unwrap();
    sqlx::query("INSERT INTO managed_replay_effects VALUES (50)")
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    assert_eq!(
        input.pending(&first.family, &first.key).await.unwrap(),
        [first.clone(), second.clone()]
    );
    let mut tx = input.begin_replay(&first).await.unwrap().unwrap();
    sqlx::query("INSERT INTO managed_replay_effects VALUES (7)")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    assert!(input.begin_replay(&first).await.unwrap().is_none());
    assert_eq!(
        input.pending(&first.family, &first.key).await.unwrap(),
        [second]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT sum(delta)::bigint FROM managed_replay_effects")
            .fetch_one(&pool)
            .await?,
        7
    );
    sqlx::query("DROP TABLE managed_replay_effects")
        .execute(&pool)
        .await?;
    pool.close().await;
    assert_eq!(
        op.accept_and_commit(&pool, durable()).await,
        Err(AdmissionFailure::Rejected(Rejection::Unavailable))
    );
    Ok(())
}

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust to prepare an isolated PostgreSQL database"]
async fn managed_input_store_rejects_stale_generation_after_route_cutover() -> Result<(), Error> {
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").expect("isolated gate fixture");
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .database("postgres")
            .username("postgres"),
    )
    .await?;

    let tenant = "managed-input-cutover-tenant";
    let application = "managed-input-cutover-app";
    let family = "managed-input-cutover-family";
    let unit = b"managed-input-cutover-unit";
    let group = "managed-input-cutover-group";
    let resource = "managed-input-cutover-resource";
    let old_ticket = Uuid::new_v4();
    let new_ticket = Uuid::new_v4();

    let installed_old: String =
        sqlx::query_scalar("SELECT parrot_shard.install($1,$2,1,$3,$4::uuid)::text")
            .bind(group)
            .bind(resource)
            .bind("managed-input-old")
            .bind(old_ticket.to_string())
            .fetch_one(&pool)
            .await?;
    assert_eq!(installed_old, old_ticket.to_string());
    sqlx::query_scalar::<_, i64>("SELECT parrot_shard.create_route($1,$2,$3,$4,$5,$6,$7)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(1_i64)
        .bind(group)
        .bind(resource)
        .fetch_one(&pool)
        .await?;
    sqlx::query_scalar::<_, i64>(
        "SELECT parrot_shard.activate_route($1,$2,$3,$4,$5,$6,$7,$8,$9::uuid,$10)",
    )
    .bind(tenant)
    .bind(application)
    .bind(family)
    .bind(unit)
    .bind(1_i64)
    .bind(1_i64)
    .bind(group)
    .bind(resource)
    .bind(old_ticket.to_string())
    .bind(0_i64)
    .fetch_one(&pool)
    .await?;

    let old_route = InputRoute::new(
        tenant,
        application,
        family,
        unit.to_vec(),
        2,
        1,
        group,
        resource,
        old_ticket,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let old_store = PostgresShardInputStore::new(pool.clone(), old_route)
        .map_err(|error| Error::Protocol(error.to_string()))?;
    let staged = ShardInputRecord::new(
        family,
        "entity",
        "cutover-operation",
        1,
        "test/input",
        b"before-cutover".to_vec(),
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    old_store
        .append(staged.clone())
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;

    let frozen: i64 = sqlx::query_scalar("SELECT parrot_shard.freeze_route($1,$2,$3,$4,$5)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(2_i64)
        .fetch_one(&pool)
        .await?;
    let sealed: i64 = sqlx::query_scalar("SELECT parrot_shard.seal_route($1,$2,$3,$4,$5,$6)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(frozen)
        .bind(1_i64)
        .fetch_one(&pool)
        .await?;
    let installed_new: String =
        sqlx::query_scalar("SELECT parrot_shard.install($1,$2,2,$3,$4::uuid)::text")
            .bind(group)
            .bind(resource)
            .bind("managed-input-new")
            .bind(new_ticket.to_string())
            .fetch_one(&pool)
            .await?;
    assert_eq!(installed_new, new_ticket.to_string());
    let active: i64 = sqlx::query_scalar(
        "SELECT parrot_shard.activate_route($1,$2,$3,$4,$5,$6,$7,$8,$9::uuid,$10)",
    )
    .bind(tenant)
    .bind(application)
    .bind(family)
    .bind(unit)
    .bind(sealed)
    .bind(1_i64)
    .bind(group)
    .bind(resource)
    .bind(new_ticket.to_string())
    .bind(1_i64)
    .fetch_one(&pool)
    .await?;

    let new_store = PostgresShardInputStore::new(
        pool.clone(),
        InputRoute::new(
            tenant,
            application,
            family,
            unit.to_vec(),
            active,
            1,
            group,
            resource,
            new_ticket,
        )
        .map_err(|error| Error::Protocol(error.to_string()))?,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    assert_eq!(
        new_store
            .pending(family, "entity")
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?
            .len(),
        1
    );
    assert!(old_store.pending(family, "entity").await.is_err());
    assert!(old_store
        .ack(family, "entity", staged.operation_id.as_str())
        .await
        .is_err());
    assert!(old_store.append(staged.clone()).await.is_err());

    new_store
        .ack(family, "entity", staged.operation_id.as_str())
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;
    assert!(new_store
        .pending(family, "entity")
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?
        .is_empty());
    let next = ShardInputRecord::new(
        family,
        "entity",
        "after-cutover",
        1,
        "test/input",
        b"after-cutover".to_vec(),
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    assert_eq!(
        new_store
            .append(next.clone())
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?
            .sequence,
        2
    );
    assert!(old_store.append(next).await.is_err());
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust to prepare an isolated PostgreSQL database"]
async fn migration_snapshot_store_runs_real_transfer_and_acquire_cutover() -> Result<(), Error> {
    let socket = std::env::var("PARROT_GATE_TEST_SOCKET").expect("isolated gate fixture");
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(socket)
            .port(5432)
            .database("postgres")
            .username("postgres"),
    )
    .await?;

    let tenant = "migration-snapshot-cutover-tenant";
    let application = "migration-snapshot-cutover-app";
    let family = "migration-snapshot-cutover-family";
    let unit = b"migration-snapshot-cutover-unit";
    let source_group = "migration-snapshot-source-group";
    let source_resource = "migration-snapshot-source-resource";
    let target_group = "migration-snapshot-target-group";
    let target_resource = "migration-snapshot-target-resource";
    let source_ticket = Uuid::new_v4();
    let target_ticket = Uuid::new_v4();

    for (group, resource, holder, ticket) in [
        (
            source_group,
            source_resource,
            "migration-source",
            source_ticket,
        ),
        (
            target_group,
            target_resource,
            "migration-target",
            target_ticket,
        ),
    ] {
        let installed: String =
            sqlx::query_scalar("SELECT parrot_shard.install($1,$2,1,$3,$4::uuid)::text")
                .bind(group)
                .bind(resource)
                .bind(holder)
                .bind(ticket.to_string())
                .fetch_one(&pool)
                .await?;
        assert_eq!(installed, ticket.to_string());
    }
    sqlx::query_scalar::<_, i64>("SELECT parrot_shard.create_route($1,$2,$3,$4,$5,$6,$7)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(1_i64)
        .bind(source_group)
        .bind(source_resource)
        .fetch_one(&pool)
        .await?;
    let source_gate: i64 = sqlx::query_scalar(
        "SELECT parrot_shard.activate_route($1,$2,$3,$4,$5,$6,$7,$8,$9::uuid,$10)",
    )
    .bind(tenant)
    .bind(application)
    .bind(family)
    .bind(unit)
    .bind(1_i64)
    .bind(1_i64)
    .bind(source_group)
    .bind(source_resource)
    .bind(source_ticket.to_string())
    .bind(0_i64)
    .fetch_one(&pool)
    .await?;
    let source = SnapshotRoute::new(
        tenant,
        application,
        family,
        unit.to_vec(),
        source_gate,
        1,
        source_group,
        source_resource,
        source_ticket,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let future_target = SnapshotRoute::new(
        tenant,
        application,
        family,
        unit.to_vec(),
        source_gate + 3,
        2,
        target_group,
        target_resource,
        target_ticket,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let store =
        PostgresShardMigrationSnapshotStore::new(pool.clone(), source.clone(), future_target)
            .map_err(|error| Error::Protocol(error.to_string()))?;
    let snapshot = ShardMigrationSnapshot::new(
        family,
        "entity",
        7,
        3,
        2,
        b"snapshot-before-cutover".to_vec(),
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    store
        .transfer(&snapshot)
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;
    store
        .transfer(&snapshot)
        .await
        .map_err(|error| Error::Protocol(error.to_string()))?;
    let conflicting =
        ShardMigrationSnapshot::new(family, "entity", 7, 3, 2, b"snapshot-conflict".to_vec())
            .map_err(|error| Error::Protocol(error.to_string()))?;
    assert!(store.transfer(&conflicting).await.is_err());

    let frozen: i64 = sqlx::query_scalar("SELECT parrot_shard.freeze_route($1,$2,$3,$4,$5)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(source_gate)
        .fetch_one(&pool)
        .await?;
    let sealed: i64 = sqlx::query_scalar("SELECT parrot_shard.seal_route($1,$2,$3,$4,$5,$6)")
        .bind(tenant)
        .bind(application)
        .bind(family)
        .bind(unit)
        .bind(frozen)
        .bind(0_i64)
        .fetch_one(&pool)
        .await?;
    let target_gate: i64 = sqlx::query_scalar(
        "SELECT parrot_shard.activate_route($1,$2,$3,$4,$5,$6,$7,$8,$9::uuid,$10)",
    )
    .bind(tenant)
    .bind(application)
    .bind(family)
    .bind(unit)
    .bind(sealed)
    .bind(2_i64)
    .bind(target_group)
    .bind(target_resource)
    .bind(target_ticket.to_string())
    .bind(0_i64)
    .fetch_one(&pool)
    .await?;
    let target = SnapshotRoute::new(
        tenant,
        application,
        family,
        unit.to_vec(),
        target_gate,
        2,
        target_group,
        target_resource,
        target_ticket,
    )
    .map_err(|error| Error::Protocol(error.to_string()))?;
    let cutover = PostgresShardMigrationSnapshotStore::new(pool.clone(), source, target)
        .map_err(|error| Error::Protocol(error.to_string()))?;
    assert!(cutover.acquire("other", "entity", 2).await.is_err());
    assert!(cutover.acquire(family, "entity", 1).await.is_err());
    assert!(cutover.acquire_batch("other", &[], 2).await.is_err());
    assert!(cutover
        .acquire_batch(family, &["entity".into()], 3)
        .await
        .is_err());
    assert!(cutover
        .acquire_optional(family, "missing", 2)
        .await
        .unwrap()
        .is_none());
    assert!(cutover
        .acquire_optional("other", "missing", 2)
        .await
        .is_err());
    assert_eq!(
        cutover
            .acquire_optional(family, "entity", 2)
            .await
            .unwrap()
            .as_ref(),
        Some(&snapshot)
    );
    assert_eq!(
        cutover
            .acquire(family, "entity", 2)
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?,
        snapshot
    );
    assert_eq!(
        cutover
            .observe("entity")
            .await
            .map_err(|error| Error::Protocol(error.to_string()))?,
        Some(snapshot.clone())
    );
    let gate = cutover.routing_gate().unwrap();
    let mut destination = cutover.source().clone();
    destination.layout = 3;
    destination.gate_version = target_gate + 3;
    let reverse = PostgresShardMigrationSnapshotStore::new(
        pool.clone(),
        cutover.target().clone(),
        destination,
    )
    .unwrap();
    let mut restored = snapshot;
    restored.layout_revision = 3;
    restored.source_generation = 1;
    reverse.transfer(&restored).await.unwrap();
    reverse.transfer(&restored).await.unwrap();
    assert!(cutover.acquire_optional(family, "entity", 2).await.is_err());
    let frozen = gate.freeze_route(target_gate).await.unwrap();
    assert!(cutover
        .acquire_optional(family, "missing", 2)
        .await
        .is_err());
    let sealed = gate.seal_route(frozen, 3).await.unwrap();
    gate.activate_route(sealed, 3, source_group, source_resource, source_ticket, 3)
        .await
        .unwrap();
    assert_eq!(
        reverse.acquire(family, "entity", 3).await.unwrap(),
        restored
    );
    assert!(cutover.acquire_optional(family, "entity", 2).await.is_err());
    pool.close().await;
    Ok(())
}
