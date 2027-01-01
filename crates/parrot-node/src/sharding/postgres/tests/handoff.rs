// SPDX-License-Identifier: AGPL-3.0-only
use super::*;
use crate::sharding::{ActorResult, ShardMigrationLimiter, ShardMigrationLimits};
use std::time::Duration;

struct Business(&'static str);

#[async_trait::async_trait]
impl PostgresHandoffState for Business {
    async fn capture(
        &self,
        tx: &mut PgTransaction<'_>,
        source: &SnapshotRoute,
        layout: i64,
    ) -> ActorResult<PostgresHandoffBatch> {
        let (watermark, value): (i64, Vec<u8>) =
            sqlx::query_as("SELECT seq,body FROM business_handoff WHERE owner=$1")
                .bind(&source.directory_group)
                .fetch_one(&mut **tx)
                .await
                .unwrap();
        let snapshot = ShardMigrationSnapshot::new(
            &source.family,
            "doc",
            if source.layout == 1 { 50 } else { 1 },
            watermark as u64,
            layout as u64,
            value,
        )?;
        let mut snapshots = vec![snapshot];
        if self.0 == "duplicate" {
            snapshots.push(snapshots[0].clone());
        }
        Ok(PostgresHandoffBatch {
            watermark,
            snapshots,
        })
    }

    async fn restore(
        &self,
        tx: &mut PgTransaction<'_>,
        target: &SnapshotRoute,
        batch: &PostgresHandoffBatch,
    ) -> ActorResult<i64> {
        assert_eq!(batch.snapshots.len(), 1);
        sqlx::query(
            "INSERT INTO business_handoff AS b VALUES($1,$2,$3,1)
             ON CONFLICT(owner) DO UPDATE SET seq=excluded.seq, body=excluded.body, calls=b.calls+1"
        ).bind(&target.directory_group).bind(batch.watermark).bind(&batch.snapshots[0].payload)
            .execute(&mut **tx).await.unwrap();
        match self.0 {
            "crash" => std::process::exit(42),
            "stale" => Ok(batch.watermark - 1),
            _ => Ok(batch.watermark),
        }
    }
}

fn limiter() -> ShardMigrationLimiter {
    ShardMigrationLimiter::new(ShardMigrationLimits::default()).unwrap()
}

#[tokio::test]
#[ignore = "use python3 tools/shard_postgres_promotion.py"]
async fn promote_after_seal() -> Result<(), Error> {
    let phase = std::env::var("PARROT_HANDOFF_STEP").unwrap();
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(std::env::var("PGHOST").unwrap())
            .port(std::env::var("PGPORT").unwrap().parse().unwrap())
            .database("postgres")
            .username("fixture"),
    )
    .await?;
    let route = |version, layout, group: &str, ticket| {
        SnapshotRoute::new(
            "tenant",
            "app",
            "promoted",
            b"unit".to_vec(),
            version,
            layout,
            group,
            "resource",
            Uuid::from_u128(ticket),
        )
        .unwrap()
    };
    let source = route(2, 1, "handoff-a", 201);
    let target = route(5, 2, "handoff-b", 202);
    let store =
        PostgresShardMigrationSnapshotStore::new(pool.clone(), source.clone(), target.clone())
            .unwrap();
    let gate = store.routing_gate().unwrap();
    let host = Business("ok");
    if phase == "seal" {
        for (endpoint, generation) in [(&source, 50), (&target, 1)] {
            sqlx::query("SELECT parrot_shard.install($1,'resource',$2,'node',$3::text::uuid)")
                .bind(&endpoint.directory_group)
                .bind(generation)
                .bind(endpoint.ticket.to_string())
                .execute(&pool)
                .await?;
        }
        gate.create_route(1, "handoff-a", "resource").await.unwrap();
        gate.activate_route(1, 1, "handoff-a", "resource", source.ticket, 0)
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE business_handoff(owner text PRIMARY KEY,seq bigint,body bytea,calls int)",
        )
        .execute(&pool)
        .await?;
        sqlx::query("INSERT INTO business_handoff VALUES('handoff-a',21,'replicated',0)")
            .execute(&pool)
            .await?;
        assert_eq!(
            store.advance_handoff(&host, &limiter()).await.unwrap(),
            PostgresHandoffStep::Sealed { watermark: 21 }
        );
    } else {
        assert!(matches!(phase.as_str(), "restore" | "reconcile"));
        let before = gate.observe().await.unwrap().unwrap();
        assert_eq!(before.watermark, 21);
        assert_eq!(before.gate_version, if phase == "restore" { 4 } else { 5 });
        assert!(gate
            .require_route(2, 1, "handoff-a", "resource", source.ticket)
            .await
            .is_err());
        assert_eq!(
            store.advance_handoff(&host, &limiter()).await.unwrap(),
            PostgresHandoffStep::Restored { watermark: 21 }
        );
        let result: (i64, Vec<u8>, i32) =
            sqlx::query_as("SELECT seq,body,calls FROM business_handoff WHERE owner='handoff-b'")
                .fetch_one(&pool)
                .await?;
        assert_eq!(result, (21, b"replicated".to_vec(), 1));
    }
    pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "use bash tools/shard_routing_gate.sh --rust"]
async fn restart_and_reverse() -> Result<(), Error> {
    let pool = PgPool::connect_with(
        PgConnectOptions::new()
            .socket(std::env::var("PARROT_GATE_TEST_SOCKET").unwrap())
            .port(5432)
            .database("postgres")
            .username("postgres"),
    )
    .await?;
    let route = |version, layout, group: &str, ticket| {
        SnapshotRoute::new(
            "tenant",
            "app",
            "handoff",
            b"unit".to_vec(),
            version,
            layout,
            group,
            "resource",
            Uuid::from_u128(ticket),
        )
        .unwrap()
    };
    let source = route(2, 1, "handoff-a", 101);
    let target = route(5, 2, "handoff-b", 102);
    let store =
        PostgresShardMigrationSnapshotStore::new(pool.clone(), source.clone(), target.clone())
            .unwrap();
    const CHILD: &str = "PARROT_HANDOFF_CRASH";
    if std::env::var_os(CHILD).is_some() {
        let result = store.advance_handoff(&Business("crash"), &limiter()).await;
        panic!("expected process termination, got {result:?}");
    }
    let gate = store.routing_gate().unwrap();
    for (endpoint, generation) in [(&source, 50), (&target, 1)] {
        sqlx::query("SELECT parrot_shard.install($1,'resource',$2,'node',$3::text::uuid)")
            .bind(&endpoint.directory_group)
            .bind(generation)
            .bind(endpoint.ticket.to_string())
            .execute(&pool)
            .await?;
    }
    gate.create_route(1, "handoff-a", "resource").await.unwrap();
    gate.activate_route(1, 1, "handoff-a", "resource", source.ticket, 0)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE business_handoff(owner text PRIMARY KEY,seq bigint,body bytea,calls int)",
    )
    .execute(&pool)
    .await?;
    sqlx::query("INSERT INTO business_handoff VALUES('handoff-a',8,'before',0)")
        .execute(&pool)
        .await?;
    assert!(store
        .advance_handoff(&Business("duplicate"), &limiter())
        .await
        .is_err());
    let tiny = ShardMigrationLimiter::new(ShardMigrationLimits {
        burst_bytes: 3,
        ..Default::default()
    })
    .unwrap();
    let host = Business("ok");
    assert!(store.advance_handoff(&host, &tiny).await.is_err());
    assert!(store.observe("doc").await.unwrap().is_none());
    assert_eq!(gate.observe().await.unwrap().unwrap().gate_version, 2);

    // The final business commit is still in flight when the seal begins.
    let mut writer = pool.begin().await?;
    gate.require_route_tx(&mut writer, 2, 1, "handoff-a", "resource", source.ticket)
        .await
        .unwrap();
    sqlx::query("UPDATE business_handoff SET seq=9,body='last'")
        .execute(&mut *writer)
        .await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer)
        .await?;
    let seal = async { store.advance_handoff(&host, &limiter()).await.unwrap() };
    let release =
        async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !sqlx::query_scalar::<_,bool>(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))"
            ).bind(pid).fetch_one(&pool).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            })
            .await
            .unwrap();
            writer.commit().await.unwrap();
        };
    let (sealed, ()) = tokio::join!(seal, release);
    assert_eq!(sealed, PostgresHandoffStep::Sealed { watermark: 9 });
    assert!(gate
        .activate_route(4, 2, "handoff-b", "resource", target.ticket, 9)
        .await
        .is_err());
    let wrong = PostgresShardMigrationSnapshotStore::new(
        pool.clone(),
        source.clone(),
        route(5, 2, "handoff-a", 101),
    )
    .unwrap();
    assert!(wrong.advance_handoff(&host, &limiter()).await.is_err());
    assert!(store
        .advance_handoff(&Business("stale"), &limiter())
        .await
        .is_err());
    let child = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "sharding::postgres::tests::handoff::restart_and_reverse",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(child.status.code(), Some(42), "{child:?}");
    assert_eq!(
        gate.observe().await.unwrap().unwrap().phase,
        RoutingGatePhase::Sealed
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM business_handoff")
        .fetch_one(&pool)
        .await?;
    assert_eq!(count, 1);
    let resume = || async { store.advance_handoff(&host, &limiter()).await.unwrap() };
    let restored = PostgresHandoffStep::Restored { watermark: 9 };
    assert_eq!(tokio::join!(resume(), resume()), (restored, restored));
    assert_eq!(resume().await, restored);
    let result: (i64, Vec<u8>, i32) =
        sqlx::query_as("SELECT seq,body,calls FROM business_handoff WHERE owner='handoff-b'")
            .fetch_one(&pool)
            .await?;
    assert_eq!(result, (9, b"last".to_vec(), 1));
    let mut writer = pool.begin().await?;
    gate.require_route_tx(&mut writer, 5, 2, "handoff-b", "resource", target.ticket)
        .await
        .unwrap();
    sqlx::query("UPDATE business_handoff SET seq=10,body='back' WHERE owner='handoff-b'")
        .execute(&mut *writer)
        .await?;
    writer.commit().await?;
    let reverse = PostgresShardMigrationSnapshotStore::new(
        pool.clone(),
        target,
        route(8, 3, "handoff-a", 101),
    )
    .unwrap();
    assert_eq!(
        reverse.advance_handoff(&host, &limiter()).await.unwrap(),
        PostgresHandoffStep::Sealed { watermark: 10 }
    );
    assert_eq!(
        reverse.advance_handoff(&host, &limiter()).await.unwrap(),
        PostgresHandoffStep::Restored { watermark: 10 }
    );
    assert!(store.advance_handoff(&host, &limiter()).await.is_err());
    let result: (i64, Vec<u8>, i32) =
        sqlx::query_as("SELECT seq,body,calls FROM business_handoff WHERE owner='handoff-a'")
            .fetch_one(&pool)
            .await?;
    assert_eq!(result, (10, b"back".to_vec(), 1));
    pool.close().await;
    Ok(())
}
