//! PostgreSQL-backed routing gate for migrations between Directory groups.
//!
//! The gate is the shared authority for a logical migration unit. Directory
//! generations are scoped to their own authority group and must never be
//! compared directly. Callers advance the gate with compare-and-swap
//! functions, persist the source watermark, and only then activate a target.

use super::super::{error, ActorResult};
use sqlx::{PgConnection, PgPool, PgTransaction, Row};
use uuid::Uuid;

/// Stable identity shared by all route versions of one logical migration unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingGateKey {
    pub tenant: String,
    pub application: String,
    pub family: String,
    pub unit: Vec<u8>,
}

impl RoutingGateKey {
    pub fn new(
        tenant: impl Into<String>,
        application: impl Into<String>,
        family: impl Into<String>,
        unit: impl Into<Vec<u8>>,
    ) -> ActorResult<Self> {
        let key = Self {
            tenant: tenant.into(),
            application: application.into(),
            family: family.into(),
            unit: unit.into(),
        };
        key.validate()?;
        Ok(key)
    }

    fn validate(&self) -> ActorResult<()> {
        if !(1..=256).contains(&self.tenant.len())
            || !(1..=256).contains(&self.application.len())
            || !(1..=64).contains(&self.family.len())
            || !(1..=512).contains(&self.unit.len())
            || self
                .tenant
                .bytes()
                .chain(self.application.bytes())
                .chain(self.family.bytes())
                .any(|byte| byte == 0)
        {
            return Err(error("invalid PostgreSQL routing gate key"));
        }
        Ok(())
    }
}

/// State of a logical route in the shared gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutingGatePhase {
    Active,
    Frozen,
    Sealed,
}

impl RoutingGatePhase {
    fn parse(value: &str) -> ActorResult<Self> {
        match value {
            "active" => Ok(Self::Active),
            "frozen" => Ok(Self::Frozen),
            "sealed" => Ok(Self::Sealed),
            _ => Err(error("unsupported PostgreSQL routing gate phase")),
        }
    }
}

/// Read-only route state returned by the gate observation function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingGateObservation {
    pub gate_version: i64,
    pub active_layout: i64,
    pub directory_group: String,
    pub owner_resource: String,
    pub phase: RoutingGatePhase,
    pub watermark: i64,
}

impl RoutingGateObservation {
    fn read(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        let phase = row
            .try_get::<String, _>("phase")
            .map_err(|decode_error| sqlx::Error::Decode(decode_error.to_string().into()))
            .and_then(|value| {
                RoutingGatePhase::parse(&value)
                    .map_err(|decode_error| sqlx::Error::Decode(decode_error.to_string().into()))
            })?;
        Ok(Self {
            gate_version: row.try_get("gate_version")?,
            active_layout: row.try_get("active_layout")?,
            directory_group: row.try_get("directory_group")?,
            owner_resource: row.try_get("owner_resource")?,
            phase,
            watermark: row.try_get("watermark")?,
        })
    }
}

/// Trusted host client for the shared PostgreSQL routing gate.
#[derive(Clone)]
pub struct PostgresRoutingGate {
    pool: PgPool,
    key: RoutingGateKey,
}

impl PostgresRoutingGate {
    pub fn new(pool: PgPool, key: RoutingGateKey) -> Self {
        Self { pool, key }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn key(&self) -> &RoutingGateKey {
        &self.key
    }

    pub async fn create_route(
        &self,
        layout: i64,
        directory_group: &str,
        owner_resource: &str,
    ) -> ActorResult<i64> {
        validate_route_fields(layout, directory_group, owner_resource)?;
        sqlx::query_scalar("SELECT parrot_shard.create_route($1,$2,$3,$4,$5,$6,$7)")
            .bind(&self.key.tenant)
            .bind(&self.key.application)
            .bind(&self.key.family)
            .bind(&self.key.unit)
            .bind(layout)
            .bind(directory_group)
            .bind(owner_resource)
            .fetch_one(&self.pool)
            .await
            .map_err(|sql_error| error(sql_error.to_string()))
    }

    pub async fn freeze_route(&self, expected: i64) -> ActorResult<i64> {
        validate_version(expected, "expected gate version")?;
        sqlx::query_scalar("SELECT parrot_shard.freeze_route($1,$2,$3,$4,$5)")
            .bind(&self.key.tenant)
            .bind(&self.key.application)
            .bind(&self.key.family)
            .bind(&self.key.unit)
            .bind(expected)
            .fetch_one(&self.pool)
            .await
            .map_err(|sql_error| error(sql_error.to_string()))
    }

    pub async fn seal_route(&self, expected: i64, final_seq: i64) -> ActorResult<i64> {
        validate_version(expected, "expected gate version")?;
        if final_seq < 0 {
            return Err(error("routing gate watermark must be non-negative"));
        }
        sqlx::query_scalar("SELECT parrot_shard.seal_route($1,$2,$3,$4,$5,$6)")
            .bind(&self.key.tenant)
            .bind(&self.key.application)
            .bind(&self.key.family)
            .bind(&self.key.unit)
            .bind(expected)
            .bind(final_seq)
            .fetch_one(&self.pool)
            .await
            .map_err(|sql_error| error(sql_error.to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn activate_route(
        &self,
        expected: i64,
        layout: i64,
        directory_group: &str,
        owner_resource: &str,
        ticket: Uuid,
        restored_seq: i64,
    ) -> ActorResult<i64> {
        validate_version(expected, "expected gate version")?;
        validate_route_fields(layout, directory_group, owner_resource)?;
        if restored_seq < 0 {
            return Err(error(
                "restored routing gate watermark must be non-negative",
            ));
        }
        sqlx::query_scalar(
            "SELECT parrot_shard.activate_route($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid,$10)",
        )
        .bind(&self.key.tenant)
        .bind(&self.key.application)
        .bind(&self.key.family)
        .bind(&self.key.unit)
        .bind(expected)
        .bind(layout)
        .bind(directory_group)
        .bind(owner_resource)
        .bind(ticket.to_string())
        .bind(restored_seq)
        .fetch_one(&self.pool)
        .await
        .map_err(|sql_error| error(sql_error.to_string()))
    }

    /// Observe route state for reconciliation only. This never grants write
    /// permission or returns a bearer ticket.
    pub async fn observe(&self) -> ActorResult<Option<RoutingGateObservation>> {
        sqlx::query("SELECT * FROM parrot_shard.observe_route($1,$2,$3,$4)")
            .bind(&self.key.tenant)
            .bind(&self.key.application)
            .bind(&self.key.family)
            .bind(&self.key.unit)
            .fetch_optional(&self.pool)
            .await
            .map_err(|sql_error| error(sql_error.to_string()))?
            .map(|row| {
                RoutingGateObservation::read(&row)
                    .map_err(|decode_error| error(decode_error.to_string()))
            })
            .transpose()
    }

    /// Recheck a route in a short, standalone database transaction.
    ///
    /// Use [`Self::require_route_tx`] when the route proof must protect a
    /// business write in the caller's transaction. This pool method releases
    /// its locks as soon as the function returns.
    pub async fn require_route(
        &self,
        expected: i64,
        layout: i64,
        directory_group: &str,
        owner_resource: &str,
        ticket: Uuid,
    ) -> ActorResult<()> {
        let mut connection = self
            .pool
            .acquire()
            .await
            .map_err(|sql_error| error(sql_error.to_string()))?;
        self.require_route_on_connection(
            &mut connection,
            expected,
            layout,
            directory_group,
            owner_resource,
            ticket,
        )
        .await
    }

    /// Recheck a route while the caller's PostgreSQL transaction holds the
    /// gate and Directory-ticket locks. Keep the returned transaction open
    /// through the protected business write and its commit.
    pub async fn require_route_tx(
        &self,
        tx: &mut PgTransaction<'_>,
        expected: i64,
        layout: i64,
        directory_group: &str,
        owner_resource: &str,
        ticket: Uuid,
    ) -> ActorResult<()> {
        self.require_route_on_connection(
            tx,
            expected,
            layout,
            directory_group,
            owner_resource,
            ticket,
        )
        .await
    }

    async fn require_route_on_connection(
        &self,
        connection: &mut PgConnection,
        expected: i64,
        layout: i64,
        directory_group: &str,
        owner_resource: &str,
        ticket: Uuid,
    ) -> ActorResult<()> {
        validate_version(expected, "expected gate version")?;
        validate_route_fields(layout, directory_group, owner_resource)?;
        sqlx::query("SELECT parrot_shard.require_route($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)")
            .bind(&self.key.tenant)
            .bind(&self.key.application)
            .bind(&self.key.family)
            .bind(&self.key.unit)
            .bind(expected)
            .bind(layout)
            .bind(directory_group)
            .bind(owner_resource)
            .bind(ticket.to_string())
            .fetch_one(&mut *connection)
            .await
            .map(|_| ())
            .map_err(|sql_error| error(sql_error.to_string()))
    }
}

fn validate_version(version: i64, label: &str) -> ActorResult<()> {
    if version <= 0 {
        return Err(error(format!("{label} must be positive")));
    }
    Ok(())
}

fn validate_route_fields(
    layout: i64,
    directory_group: &str,
    owner_resource: &str,
) -> ActorResult<()> {
    validate_version(layout, "routing gate layout")?;
    if !(1..=1011).contains(&directory_group.len())
        || !(1..=512).contains(&owner_resource.len())
        || directory_group
            .bytes()
            .chain(owner_resource.bytes())
            .any(|byte| byte == 0)
    {
        return Err(error("invalid PostgreSQL routing gate route"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_validation_rejects_empty_and_nul_fields() {
        assert!(RoutingGateKey::new("", "app", "family", vec![1]).is_err());
        assert!(RoutingGateKey::new("tenant", "app\0", "family", vec![1]).is_err());
        assert!(RoutingGateKey::new("tenant", "app", "family", Vec::new()).is_err());
        assert!(RoutingGateKey::new("tenant", "app", "family", vec![1]).is_ok());
    }

    #[test]
    fn key_validation_enforces_wire_bounds() {
        assert!(RoutingGateKey::new("t".repeat(257), "app", "family", vec![1]).is_err());
        assert!(RoutingGateKey::new("tenant", "a".repeat(257), "family", vec![1]).is_err());
        assert!(RoutingGateKey::new("tenant", "app", "f".repeat(65), vec![1]).is_err());
        assert!(RoutingGateKey::new("tenant", "app", "family", vec![1; 513]).is_err());
        assert!(RoutingGateKey::new("t", "a", "f", vec![0; 512]).is_ok());
    }

    #[test]
    fn route_fields_reject_non_positive_versions_and_control_nul() {
        assert!(validate_route_fields(0, "group", "resource").is_err());
        assert!(validate_route_fields(1, "group\0", "resource").is_err());
        assert!(validate_route_fields(1, "group", "resource").is_ok());
    }

    #[test]
    fn route_fields_enforce_directory_and_resource_bounds() {
        assert!(validate_route_fields(1, &"g".repeat(1012), "resource").is_err());
        assert!(validate_route_fields(1, "group", &"r".repeat(513)).is_err());
        assert!(validate_route_fields(1, &"g".repeat(1011), &"r".repeat(512)).is_ok());
    }

    #[test]
    fn phases_are_strict() {
        assert_eq!(
            RoutingGatePhase::parse("active").unwrap(),
            RoutingGatePhase::Active
        );
        assert_eq!(
            RoutingGatePhase::parse("frozen").unwrap(),
            RoutingGatePhase::Frozen
        );
        assert_eq!(
            RoutingGatePhase::parse("sealed").unwrap(),
            RoutingGatePhase::Sealed
        );
        assert!(RoutingGatePhase::parse("unknown").is_err());
    }
}
