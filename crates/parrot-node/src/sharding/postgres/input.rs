//! PostgreSQL-backed durable input staging for managed shard entities.
//!
//! The route proof is checked inside every database transaction.  A commit
//! error is deliberately returned as an ordinary actor error so callers can
//! retry the exact operation identity and reconcile the existing row.

use super::super::{
    error,
    migration::{
        ShardInputLimits, ShardInputReceipt, ShardInputReceiptState, ShardInputRecord,
        ShardInputStore,
    },
    ActorResult, ShardEntity,
};
use async_trait::async_trait;
use sqlx::{postgres::PgArguments, query::Query, Error, PgPool, Postgres, Row};
use uuid::Uuid;

/// The authenticated route and fencing identity used by the input store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InputRoute {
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

impl InputRoute {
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
            return Err(error("invalid PostgreSQL shard input route"));
        }
        Ok(())
    }
}

/// Transactional PostgreSQL implementation of [`ShardInputStore`].
#[derive(Clone)]
pub struct PostgresShardInputStore {
    pool: PgPool,
    route: InputRoute,
    entity_key: Option<String>,
    limits: ShardInputLimits,
}

impl PostgresShardInputStore {
    pub fn new(pool: PgPool, route: InputRoute) -> ActorResult<Self> {
        route.validate()?;
        Ok(Self {
            pool,
            route,
            entity_key: None,
            limits: ShardInputLimits::default(),
        })
    }

    /// Bind a store to the currently activated PostgreSQL-fenced entity.
    ///
    /// The returned store carries the entity's exact generation ticket and
    /// cannot be reused after that activation is retired. A new activation
    /// must construct a new store so every transaction is fenced by the
    /// current ownership generation.
    #[allow(clippy::too_many_arguments)]
    pub fn from_entity(
        pool: PgPool,
        entity: &ShardEntity,
        tenant: impl Into<String>,
        application: impl Into<String>,
        unit: impl Into<Vec<u8>>,
        gate_version: i64,
        layout: i64,
        limits: ShardInputLimits,
    ) -> ActorResult<Self> {
        let activation = entity
            .effect_ticket
            .as_ref()
            .ok_or_else(|| error("managed input requires a PostgreSQL-fenced activation"))?;
        let route = InputRoute::new(
            tenant,
            application,
            activation.family.clone(),
            unit,
            gate_version,
            layout,
            activation.group.clone(),
            activation.resource.clone(),
            activation.ticket,
        )?;
        let mut store = Self::new(pool, route)?.with_limits(limits)?;
        store.entity_key = Some(activation.key.clone());
        Ok(store)
    }

    fn check_entity(&self, family: &str, key: &str) -> ActorResult<()> {
        if family != self.route.family
            || self.entity_key.as_deref().is_some_and(|bound| key != bound)
        {
            return Err(error("shard input entity does not match route"));
        }
        if key.is_empty() || key.len() > 256 || key == "." || key == ".." {
            return Err(error("invalid shard input key"));
        }
        Ok(())
    }

    pub fn with_limits(mut self, limits: ShardInputLimits) -> ActorResult<Self> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn route(&self) -> &InputRoute {
        &self.route
    }

    /// Open a transaction that already contains the acknowledgement of this
    /// exact replay. Apply business writes in it and commit before returning
    /// success from MemoryEntity::receive_staged. Dropping it rolls both back.
    /// None means the retained receipt proves the replay already committed.
    /// Missing, stale, out-of-order and conflicting records fail closed.
    pub async fn begin_replay(
        &self,
        record: &ShardInputRecord,
    ) -> ActorResult<Option<sqlx::PgTransaction<'static>>> {
        record.validate()?;
        self.check_entity(&record.family, &record.key)?;
        if record.sequence == 0 {
            return Err(error("missing managed input sequence"));
        }
        let sequence =
            i64::try_from(record.sequence).map_err(|_| error("invalid managed input sequence"))?;
        let layout = i64::try_from(record.layout_revision)
            .map_err(|_| error("invalid managed input layout"))?;
        let receipts = i64::try_from(self.limits.max_completed_receipts)
            .map_err(|_| error("invalid managed input receipt budget"))?;
        let mut tx = self.pool.begin().await.map_err(Self::db)?;
        sqlx::query("SET LOCAL synchronous_commit = on")
            .execute(&mut *tx)
            .await
            .map_err(Self::db)?;
        let row = Self::route_params(
            &self.route,
            sqlx::query(
                "SELECT parrot_shard.begin_managed_replay(\
                    ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,\
                    $10,$11,$12,$13,$14,$15,$16)",
            ),
        )
        .bind(&record.key)
        .bind(&record.operation_id)
        .bind(sequence)
        .bind(layout)
        .bind(&record.type_key)
        .bind(&record.payload)
        .bind(receipts)
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::db)?;
        if row.try_get::<bool, _>(0).map_err(Self::db)? {
            Ok(Some(tx))
        } else {
            tx.rollback().await.map_err(Self::db)?;
            Ok(None)
        }
    }

    fn route_params<'a>(
        route: &'a InputRoute,
        query: Query<'a, Postgres, PgArguments>,
    ) -> Query<'a, Postgres, PgArguments> {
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

    fn db(db_error: Error) -> parrot_api::errors::ActorError {
        error(db_error.to_string())
    }

    fn record(
        route: &InputRoute,
        key: &str,
        row: &sqlx::postgres::PgRow,
    ) -> ActorResult<ShardInputRecord> {
        let payload_sha256: Vec<u8> = row.try_get("payload_sha256").map_err(Self::db)?;
        let record = ShardInputRecord {
            family: route.family.clone(),
            key: key.to_owned(),
            operation_id: row.try_get("operation_id").map_err(Self::db)?,
            sequence: u64::try_from(row.try_get::<i64, _>("sequence").map_err(Self::db)?)
                .map_err(|_| error("PostgreSQL shard input sequence overflow"))?,
            layout_revision: u64::try_from(
                row.try_get::<i64, _>("layout_revision").map_err(Self::db)?,
            )
            .map_err(|_| error("PostgreSQL shard input layout revision overflow"))?,
            type_key: row.try_get("type_key").map_err(Self::db)?,
            payload: row.try_get("payload").map_err(Self::db)?,
            payload_sha256: hex::encode(payload_sha256),
        };
        record.validate()?;
        Ok(record)
    }
}

#[async_trait]
impl ShardInputStore for PostgresShardInputStore {
    async fn append(&self, record: ShardInputRecord) -> ActorResult<ShardInputRecord> {
        record.validate()?;
        self.limits.validate()?;
        self.check_entity(&record.family, &record.key)?;
        if record.layout_revision
            != u64::try_from(self.route.layout)
                .map_err(|_| error("invalid PostgreSQL shard input layout"))?
        {
            return Err(error("shard input route does not match record"));
        }
        if record.payload.len() > self.limits.max_record_bytes {
            return Err(error("shard input payload exceeds record budget"));
        }
        let digest = hex::decode(&record.payload_sha256)
            .map_err(|_| error("invalid shard input payload digest"))?;
        let layout_revision = i64::try_from(record.layout_revision)
            .map_err(|_| error("PostgreSQL shard input layout revision exceeds bigint"))?;
        let max_pending_items = i64::try_from(self.limits.max_pending_items)
            .map_err(|_| error("PostgreSQL shard input item budget exceeds bigint"))?;
        let max_pending_bytes = i64::try_from(self.limits.max_pending_bytes)
            .map_err(|_| error("PostgreSQL shard input byte budget exceeds bigint"))?;
        let max_completed_receipts = i64::try_from(self.limits.max_completed_receipts)
            .map_err(|_| error("PostgreSQL shard input receipt budget exceeds bigint"))?;
        let mut tx = self.pool.begin().await.map_err(Self::db)?;
        let row = Self::route_params(
            &self.route,
            sqlx::query(
                "SELECT * FROM parrot_shard.append_managed_input(\
                    ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,\
                    $10,$11,$12,$13,$14,$15,$16,$17,$18)",
            ),
        )
        .bind(&record.key)
        .bind(&record.operation_id)
        .bind(layout_revision)
        .bind(&record.type_key)
        .bind(&record.payload)
        .bind(digest)
        .bind(max_pending_items)
        .bind(max_pending_bytes)
        .bind(max_completed_receipts)
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::db)?;
        let result = Self::record(&self.route, &record.key, &row)?;
        tx.commit().await.map_err(Self::db)?;
        Ok(result)
    }

    async fn pending(&self, family: &str, key: &str) -> ActorResult<Vec<ShardInputRecord>> {
        self.check_entity(family, key)?;
        let mut tx = self.pool.begin().await.map_err(Self::db)?;
        let rows = Self::route_params(
            &self.route,
            sqlx::query(
                "SELECT * FROM parrot_shard.pending_managed_input(\
                    ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof, $10)",
            ),
        )
        .bind(key)
        .fetch_all(&mut *tx)
        .await
        .map_err(Self::db)?;
        let result = rows
            .iter()
            .map(|row| Self::record(&self.route, key, row))
            .collect::<ActorResult<Vec<_>>>()?;
        tx.commit().await.map_err(Self::db)?;
        Ok(result)
    }

    async fn ack(&self, family: &str, key: &str, operation_id: &str) -> ActorResult<()> {
        self.check_entity(family, key)?;
        let max_completed_receipts = i64::try_from(self.limits.max_completed_receipts)
            .map_err(|_| error("PostgreSQL shard input receipt budget exceeds bigint"))?;
        let mut tx = self.pool.begin().await.map_err(Self::db)?;
        Self::route_params(
            &self.route,
            sqlx::query(
                "SELECT parrot_shard.ack_managed_input(\
                    ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,\
                    $10,$11,$12)",
            ),
        )
        .bind(key)
        .bind(operation_id)
        .bind(max_completed_receipts)
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::db)?;
        tx.commit().await.map_err(Self::db)
    }

    async fn lookup(
        &self,
        family: &str,
        key: &str,
        operation_id: &str,
    ) -> ActorResult<Option<ShardInputReceipt>> {
        self.check_entity(family, key)?;
        if operation_id.is_empty() || operation_id.len() > 128 {
            return Err(error("invalid shard input operation id"));
        }
        let mut tx = self.pool.begin().await.map_err(Self::db)?;
        let row = Self::route_params(
            &self.route,
            sqlx::query(
                "SELECT * FROM parrot_shard.lookup_managed_input(\
                    ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof, $10, $11)",
            ),
        )
        .bind(key)
        .bind(operation_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(Self::db)?;
        let receipt = row
            .map(|row| -> ActorResult<ShardInputReceipt> {
                Ok(ShardInputReceipt {
                    record: Self::record(&self.route, key, &row)?,
                    state: if row.try_get::<bool, _>("acknowledged").map_err(Self::db)? {
                        ShardInputReceiptState::Completed
                    } else {
                        ShardInputReceiptState::Pending
                    },
                })
            })
            .transpose()?;
        tx.commit().await.map_err(Self::db)?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_route_rejects_invalid_identity_before_pool_use() {
        let ticket = Uuid::new_v4();
        assert!(InputRoute::new(
            "tenant",
            "app",
            "family",
            vec![1],
            1,
            1,
            "group",
            "resource",
            ticket
        )
        .is_ok());
        assert!(InputRoute::new(
            "",
            "app",
            "family",
            vec![1],
            1,
            1,
            "group",
            "resource",
            ticket
        )
        .is_err());
        assert!(InputRoute::new(
            "tenant",
            "app",
            "family",
            Vec::new(),
            1,
            1,
            "group",
            "resource",
            ticket
        )
        .is_err());
        assert!(InputRoute::new(
            "tenant",
            "app",
            "family",
            vec![1],
            0,
            1,
            "group",
            "resource",
            ticket
        )
        .is_err());
    }

    #[test]
    fn input_limits_are_checked_before_sql_execution() {
        assert!(ShardInputLimits::default().validate().is_ok());
        assert!(ShardInputLimits {
            max_pending_items: 0,
            ..ShardInputLimits::default()
        }
        .validate()
        .is_err());
    }
}
