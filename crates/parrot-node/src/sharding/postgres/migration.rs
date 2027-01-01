//! PostgreSQL-backed migration snapshots.
//!
//! The database is used as the durable handoff ledger, while the application
//! still owns snapshot serialization.  A transfer is admitted under the
//! source route proof and an acquisition is admitted under the sealed or
//! active target route.  Callers must treat a failed commit as unknown and
//! retry or observe the same `(tenant, application, family, unit, key)` row.

use super::super::{
    error, ActorResult, ShardMigrationSnapshot, ShardMigrationSnapshotStore,
    MAX_SHARD_MIGRATION_SNAPSHOT_BYTES,
};
use super::routing_gate::{PostgresRoutingGate, RoutingGateKey};
use async_trait::async_trait;
use sqlx::{postgres::PgRow, Error, PgPool, PgTransaction, Postgres, Row};
use uuid::Uuid;

mod handoff;
pub use handoff::{PostgresHandoffBatch, PostgresHandoffState, PostgresHandoffStep};

/// A route proof used by the migration SQL functions.  The ticket must be the
/// exact value returned by Directory fencing for the route's current owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRoute {
    pub tenant: String,
    pub application: String,
    pub family: String,
    pub unit: Vec<u8>,
    pub gate_version: i64,
    pub layout: i64,
    pub directory_group: String,
    pub resource: String,
    pub ticket: Uuid,
}

impl SnapshotRoute {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tenant: impl Into<String>,
        application: impl Into<String>,
        family: impl Into<String>,
        unit: impl Into<Vec<u8>>,
        gate_version: i64,
        layout: i64,
        directory_group: impl Into<String>,
        resource: impl Into<String>,
        ticket: Uuid,
    ) -> ActorResult<Self> {
        let route = Self {
            tenant: tenant.into(),
            application: application.into(),
            family: family.into(),
            unit: unit.into(),
            gate_version,
            layout,
            directory_group: directory_group.into(),
            resource: resource.into(),
            ticket,
        };
        route.validate()?;
        Ok(route)
    }

    fn validate(&self) -> ActorResult<()> {
        if !(1..=256).contains(&self.tenant.len())
            || !(1..=256).contains(&self.application.len())
            || !(1..=64).contains(&self.family.len())
            || !(1..=512).contains(&self.unit.len())
            || self.gate_version <= 0
            || self.layout <= 0
            || !(1..=1011).contains(&self.directory_group.len())
            || !(1..=512).contains(&self.resource.len())
            || self
                .tenant
                .bytes()
                .chain(self.application.bytes())
                .chain(self.family.bytes())
                .chain(self.directory_group.bytes())
                .chain(self.resource.bytes())
                .any(|byte| byte == 0)
        {
            return Err(error("invalid PostgreSQL migration route"));
        }
        Ok(())
    }
}

/// Durable migration snapshot store backed by migrations 007 and 010.
#[derive(Clone)]
pub struct PostgresShardMigrationSnapshotStore {
    pool: PgPool,
    source: SnapshotRoute,
    target: SnapshotRoute,
}

impl PostgresShardMigrationSnapshotStore {
    pub fn new(pool: PgPool, source: SnapshotRoute, target: SnapshotRoute) -> ActorResult<Self> {
        source.validate()?;
        target.validate()?;
        if source.family != target.family
            || source.tenant != target.tenant
            || source.application != target.application
            || source.unit != target.unit
            || target.layout <= source.layout
        {
            return Err(error(
                "PostgreSQL migration routes do not describe one handoff",
            ));
        }
        Ok(Self {
            pool,
            source,
            target,
        })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn source(&self) -> &SnapshotRoute {
        &self.source
    }

    pub fn target(&self) -> &SnapshotRoute {
        &self.target
    }

    /// Return the shared routing gate for this migration unit. The snapshot
    /// store and the gate intentionally use the same pool and logical key so
    /// callers can freeze, seal, transfer, acquire and activate under one
    /// durable authority.
    pub fn routing_gate(&self) -> ActorResult<PostgresRoutingGate> {
        Ok(PostgresRoutingGate::new(
            self.pool.clone(),
            RoutingGateKey::new(
                self.source.tenant.clone(),
                self.source.application.clone(),
                self.source.family.clone(),
                self.source.unit.clone(),
            )?,
        ))
    }

    fn validate_target(&self, family: &str, layout: u64) -> ActorResult<()> {
        if family != self.target.family {
            return Err(error(
                "migration snapshot family does not match PostgreSQL route",
            ));
        }
        let target_layout = u64::try_from(self.target.layout)
            .map_err(|_| error("invalid PostgreSQL target layout"))?;
        if layout != target_layout {
            return Err(error(
                "migration snapshot target layout does not match PostgreSQL route",
            ));
        }
        Ok(())
    }

    fn validate_snapshot(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
        snapshot.validate()?;
        self.validate_target(&snapshot.family, snapshot.layout_revision)?;
        if snapshot.payload.len() > MAX_SHARD_MIGRATION_SNAPSHOT_BYTES {
            return Err(error("migration snapshot exceeds PostgreSQL payload limit"));
        }
        Ok(())
    }

    fn route_params<'a>(
        route: &'a SnapshotRoute,
        query: sqlx::query::Query<'a, Postgres, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::Query<'a, Postgres, sqlx::postgres::PgArguments> {
        query
            .bind(&route.tenant)
            .bind(&route.application)
            .bind(&route.family)
            .bind(&route.unit)
            .bind(route.gate_version)
            .bind(route.layout)
            .bind(&route.directory_group)
            .bind(&route.resource)
            .bind(route.ticket.to_string())
    }

    async fn transfer_tx(
        &self,
        tx: &mut PgTransaction<'_>,
        snapshot: &ShardMigrationSnapshot,
    ) -> Result<String, Error> {
        let digest = hex::decode(&snapshot.payload_sha256)
            .map_err(|error| Error::Protocol(error.to_string()))?;
        let generation = snapshot.source_generation.to_string();
        let query = sqlx::query(
            "SELECT parrot_shard.transfer_migration_snapshot(\
                ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,\
                $10,$11::numeric,$12,$13,$14,$15)",
        );
        Self::route_params(&self.source, query)
            .bind(&snapshot.key)
            .bind(generation)
            .bind(i64::try_from(snapshot.state_revision).map_err(|_| {
                Error::Protocol(
                    "migration snapshot state revision exceeds PostgreSQL bigint".into(),
                )
            })?)
            .bind(self.target.layout)
            .bind(&snapshot.payload)
            .bind(digest)
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }

    async fn acquire_tx(
        &self,
        tx: &mut PgTransaction<'_>,
        key: &str,
    ) -> Result<ShardMigrationSnapshot, Error> {
        let row = sqlx::query(
            "SELECT * FROM parrot_shard.acquire_migration_snapshot(\
                $1,$2,$3,$4,$5,$6,$7,$8,$9,$10::text::uuid)",
        )
        .bind(&self.target.tenant)
        .bind(&self.target.application)
        .bind(&self.target.family)
        .bind(&self.target.unit)
        .bind(key)
        .bind(self.target.gate_version)
        .bind(self.target.layout)
        .bind(&self.target.directory_group)
        .bind(&self.target.resource)
        .bind(self.target.ticket.to_string())
        .fetch_one(&mut **tx)
        .await?;
        Self::decode_snapshot_row(&row, &self.target.family, key, self.target.layout)
    }

    fn decode_snapshot_row(
        row: &PgRow,
        family: &str,
        key: &str,
        target_layout: i64,
    ) -> Result<ShardMigrationSnapshot, Error> {
        let source_generation = row
            .try_get::<String, _>("source_generation")?
            .parse::<u64>()
            .map_err(|error| Error::Decode(error.to_string().into()))?;
        let state_revision = u64::try_from(row.try_get::<i64, _>("state_revision")?)
            .map_err(|error| Error::Decode(error.to_string().into()))?;
        let layout_revision = u64::try_from(row.try_get::<i64, _>("layout_revision")?)
            .map_err(|error| Error::Decode(error.to_string().into()))?;
        let payload: Vec<u8> = row.try_get("payload")?;
        let digest: Vec<u8> = row.try_get("payload_sha256")?;
        let payload_sha256 = hex::encode(digest);
        if layout_revision != u64::try_from(target_layout).unwrap_or_default() {
            return Err(Error::Protocol("migration snapshot layout mismatch".into()));
        }
        ShardMigrationSnapshot::new(
            family,
            key,
            source_generation,
            state_revision,
            layout_revision,
            payload,
        )
        .map_err(|error| Error::Protocol(error.to_string()))
        .and_then(|snapshot| {
            if snapshot.payload_sha256 != payload_sha256 {
                Err(Error::Protocol("migration snapshot digest mismatch".into()))
            } else {
                Ok(snapshot)
            }
        })
    }

    /// Transfer and commit one snapshot.  A commit error is intentionally
    /// returned as a normal error.  The caller can retry the exact snapshot or
    /// use `observe` to resolve an ambiguous commit without creating another
    /// state revision.
    pub async fn transfer_and_commit(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
        self.validate_snapshot(snapshot)?;
        let mut tx = self.pool.begin().await.map_err(|e| error(e.to_string()))?;
        self.transfer_tx(&mut tx, snapshot)
            .await
            .map_err(|e| error(e.to_string()))?;
        tx.commit().await.map_err(|e| error(e.to_string()))
    }

    pub async fn acquire_and_commit(&self, key: &str) -> ActorResult<ShardMigrationSnapshot> {
        if key.is_empty() || key.len() > 256 {
            return Err(error("invalid migration snapshot key"));
        }
        let mut tx = self.pool.begin().await.map_err(|e| error(e.to_string()))?;
        let snapshot = self
            .acquire_tx(&mut tx, key)
            .await
            .map_err(|e| error(e.to_string()))?;
        tx.commit().await.map_err(|e| error(e.to_string()))?;
        Ok(snapshot)
    }

    /// Read a snapshot without target admission.  This is for resolving an
    /// unknown commit only and never grants permission to install the state.
    pub async fn observe(&self, key: &str) -> ActorResult<Option<ShardMigrationSnapshot>> {
        let row =
            sqlx::query("SELECT * FROM parrot_shard.observe_migration_snapshot($1,$2,$3,$4,$5)")
                .bind(&self.source.tenant)
                .bind(&self.source.application)
                .bind(&self.source.family)
                .bind(&self.source.unit)
                .bind(key)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| error(e.to_string()))?;
        row.map(|row| {
            Self::decode_snapshot_row(&row, &self.source.family, key, self.target.layout)
                .map_err(|e| error(e.to_string()))
        })
        .transpose()
    }
}

#[async_trait]
impl ShardMigrationSnapshotStore for PostgresShardMigrationSnapshotStore {
    async fn transfer(&self, snapshot: &ShardMigrationSnapshot) -> ActorResult<()> {
        self.transfer_and_commit(snapshot).await
    }

    async fn acquire(
        &self,
        family: &str,
        key: &str,
        target_layout_revision: u64,
    ) -> ActorResult<ShardMigrationSnapshot> {
        self.validate_target(family, target_layout_revision)?;
        self.acquire_and_commit(key).await
    }

    async fn acquire_optional(
        &self,
        family: &str,
        key: &str,
        target_layout_revision: u64,
    ) -> ActorResult<Option<ShardMigrationSnapshot>> {
        self.validate_target(family, target_layout_revision)?;
        let mut tx = self.pool.begin().await.map_err(|e| error(e.to_string()))?;
        match self.acquire_tx(&mut tx, key).await {
            Ok(snapshot) => {
                tx.commit().await.map_err(|e| error(e.to_string()))?;
                Ok(Some(snapshot))
            }
            // 007 checks route and ticket before reporting a missing row.
            Err(Error::Database(e)) if e.code().as_deref() == Some("02000") => {
                tx.rollback().await.map_err(|e| error(e.to_string()))?;
                Ok(None)
            }
            Err(e) => Err(error(e.to_string())),
        }
    }

    async fn transfer_batch(&self, snapshots: &[ShardMigrationSnapshot]) -> ActorResult<()> {
        for snapshot in snapshots {
            self.validate_snapshot(snapshot)?;
        }
        let mut tx = self.pool.begin().await.map_err(|e| error(e.to_string()))?;
        for snapshot in snapshots {
            self.transfer_tx(&mut tx, snapshot)
                .await
                .map_err(|e| error(e.to_string()))?;
        }
        tx.commit().await.map_err(|e| error(e.to_string()))
    }

    async fn acquire_batch(
        &self,
        family: &str,
        keys: &[String],
        target_layout_revision: u64,
    ) -> ActorResult<Vec<ShardMigrationSnapshot>> {
        self.validate_target(family, target_layout_revision)?;
        let mut tx = self.pool.begin().await.map_err(|e| error(e.to_string()))?;
        let mut acquired = Vec::with_capacity(keys.len());
        for key in keys {
            acquired.push(
                self.acquire_tx(&mut tx, key)
                    .await
                    .map_err(|e| error(e.to_string()))?,
            );
        }
        tx.commit().await.map_err(|e| error(e.to_string()))?;
        Ok(acquired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(layout: i64) -> SnapshotRoute {
        SnapshotRoute::new(
            "tenant",
            "application",
            "family",
            b"unit".to_vec(),
            3,
            layout,
            if layout == 1 { "source" } else { "target" },
            if layout == 1 {
                "resource-a"
            } else {
                "resource-b"
            },
            Uuid::from_u128(layout as u128),
        )
        .unwrap()
    }

    #[test]
    fn route_rejects_zero_versions_and_empty_identity() {
        assert!(SnapshotRoute::new(
            "tenant",
            "application",
            "family",
            b"unit".to_vec(),
            0,
            1,
            "source",
            "r",
            Uuid::nil()
        )
        .is_err());
        assert!(SnapshotRoute::new(
            "",
            "application",
            "family",
            b"unit".to_vec(),
            1,
            1,
            "source",
            "r",
            Uuid::nil()
        )
        .is_err());
    }

    #[tokio::test]
    async fn store_requires_one_family_and_a_forward_target_layout() {
        let pool = PgPool::connect_lazy("postgres://localhost/postgres").unwrap();
        assert!(
            PostgresShardMigrationSnapshotStore::new(pool.clone(), route(1), route(1)).is_err()
        );
        let mut target = route(2);
        target.family = "other".into();
        assert!(PostgresShardMigrationSnapshotStore::new(pool, route(1), target).is_err());
    }

    #[tokio::test]
    async fn store_exposes_the_same_logical_key_to_the_routing_gate() {
        let pool = PgPool::connect_lazy("postgres://localhost/postgres").unwrap();
        let store = PostgresShardMigrationSnapshotStore::new(pool, route(1), route(2)).unwrap();
        let gate = store.routing_gate().unwrap();
        assert_eq!(gate.key().tenant, "tenant");
        assert_eq!(gate.key().application, "application");
        assert_eq!(gate.key().family, "family");
        assert_eq!(gate.key().unit, b"unit");
    }
}
