// SPDX-License-Identifier: AGPL-3.0-only
//! Host-side bindings for deploy/postgres-shards. Only trusted hosts may call
//! these functions. Authorize each operation and commit the transaction before
//! exposing any admission, claim or result to a client.
use super::{fence::Fencing, ShardEntity};
use sqlx::{postgres::PgArguments, query::Query, Error, PgTransaction, Postgres, Row};
use uuid::Uuid;
mod admission;
mod effects;
mod input;
mod journal;
mod migration;
mod routing_gate;
pub use admission::{AdmissionFailure, DurableAdmission, Rejection};
#[cfg(test)]
mod tests;
pub use effects::{Dispatch, Effect, EffectBatch};
pub use input::{InputRoute, PostgresShardInputStore};
pub use journal::PostgresShardMigrationStore;
pub use migration::{PostgresHandoffBatch, PostgresHandoffState, PostgresHandoffStep};
pub use migration::{PostgresShardMigrationSnapshotStore, SnapshotRoute};
pub use routing_gate::{
    PostgresRoutingGate, RoutingGateKey, RoutingGateObservation, RoutingGatePhase,
};

#[derive(Clone)]
pub(super) struct Activation {
    pub(super) group: String,
    family: String,
    resource: String,
    key: String,
    pub(super) ticket: Uuid,
}

impl Activation {
    pub(super) fn new(fencing: &Fencing, resource: &str, key: &str, ticket: Uuid) -> Option<Self> {
        let Fencing::Postgres { group, family, .. } = fencing else {
            return None;
        };
        Some(Self {
            group: group.clone(),
            family: family.clone(),
            resource: resource.into(),
            key: key.into(),
            ticket,
        })
    }
}

/// Trusted routing manifest entry. A migration keeps the logical unit stable.
#[derive(Clone, Copy)]
pub struct Route<'a> {
    pub tenant: &'a str,
    pub application: &'a str,
    pub unit: &'a [u8],
    pub version: i64,
    pub layout: i64,
}

/// Durable position returned by a single-key seal. A controller that lost the
/// commit response can recover both fields from a sealed routing gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemberSeal {
    pub version: i64,
    pub watermark: i64,
}

/// A transaction-scoped API bound to one direct shard or partition member.
pub struct Operations<'a> {
    activation: &'a Activation,
    route: Route<'a>,
    key: &'a [u8],
}

impl ShardEntity {
    /// Graceful-only families cannot manufacture a database proof.
    pub fn postgres_operations<'a>(&'a self, route: Route<'a>) -> Option<Operations<'a>> {
        Some(Operations::new(self.effect_ticket.as_ref()?, route))
    }
}

impl super::PostgresPartitionMember {
    /// Seal a settled, single-entity unit in a shared PostgreSQL database
    /// (migration 015). All writes must use routed operations. Commit before
    /// passivating this key and keep its source ingress closed until cutover.
    /// Sibling keys on separate units keep their partition lease.
    pub async fn seal_single_member(
        &self,
        tx: &mut PgTransaction<'_>,
        route: Route<'_>,
    ) -> Result<MemberSeal, Error> {
        let row = self.postgres_operations(route)?
            .query("SELECT * FROM parrot_shard.seal_single_member(ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10)")
            .fetch_one(&mut **tx)
            .await?;
        Ok(MemberSeal {
            version: row.try_get("sealed_version")?,
            watermark: row.try_get("watermark")?,
        })
    }

    /// Reopen a sealed, single-key unit on a different partition at a newer
    /// layout. Supply the sealed gate version in route.version. Publish the
    /// returned version only after this transaction commits.
    pub async fn open_single_member(
        &self,
        tx: &mut PgTransaction<'_>,
        route: Route<'_>,
        restored_seq: i64,
    ) -> Result<i64, Error> {
        self.postgres_operations(route)?
            .query(routed!("open_single_member", "$11"))
            .bind(restored_seq)
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }

    /// Creates a previously absent route at version 1 and returns the active
    /// version. Only a trusted controller should bootstrap a route. Reconcile
    /// ambiguous commits with PostgresRoutingGate::observe before retrying.
    pub async fn create_route(
        &self,
        tx: &mut PgTransaction<'_>,
        route: Route<'_>,
    ) -> Result<i64, Error> {
        self.postgres_operations(route)?
            .query("SELECT parrot_shard.create_member_route(ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10)")
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }

    /// Freeze the active routing unit only after every accepted operation has
    /// settled. Seal the returned version with the controller's final watermark.
    pub async fn freeze_route(
        &self,
        tx: &mut PgTransaction<'_>,
        route: Route<'_>,
    ) -> Result<i64, Error> {
        self.postgres_operations(route)?
            .query("SELECT parrot_shard.freeze_member_route(ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10)")
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }

    /// Open a sealed route after retiring the source partition and verifying
    /// the restored watermark. Requires migration 014 and a shared database.
    /// Supply the sealed gate version and a strictly newer layout even on
    /// rollback. Publish the returned version only after committing.
    pub async fn activate_route(
        &self,
        tx: &mut PgTransaction<'_>,
        route: Route<'_>,
        restored_seq: i64,
    ) -> Result<i64, Error> {
        self.postgres_operations(route)?
            .query(routed!("activate_member_route", "$11"))
            .bind(restored_seq)
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }

    /// Operations use the member's own key and ticket. The caller supplies
    /// the trusted routing manifest and must authorize each request.
    pub fn postgres_operations<'a>(&'a self, route: Route<'a>) -> Result<Operations<'a>, Error> {
        if u64::try_from(route.layout).ok() != Some(self.layout_revision) {
            return Err(Error::Protocol(
                "route layout differs from member installation".into(),
            ));
        }
        Ok(Operations::new(&self.activation, route))
    }
}

impl<'a> Operations<'a> {
    fn new(activation: &'a Activation, route: Route<'a>) -> Self {
        Self {
            activation,
            route,
            key: activation.key.as_bytes(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Pending,
    Claimed,
    Completed,
    Expired,
    AwaitingEffect,
    Unknown,
    Partial,
}
impl Status {
    fn parse(s: &str) -> Result<Self, Error> {
        Ok(match s {
            "Pending" => Self::Pending,
            "Claimed" => Self::Claimed,
            "Completed" => Self::Completed,
            "Expired" => Self::Expired,
            "AwaitingEffect" => Self::AwaitingEffect,
            "Unknown" => Self::Unknown,
            "Partial" => Self::Partial,
            _ => return Err(Error::Protocol("unsupported shard operation status".into())),
        })
    }
}

pub struct Submission<'a> {
    pub caller: &'a str,
    pub operation: &'a str,
    pub canonical_input: &'a [u8],
    /// Absolute UTC Unix time. A retry must not reset a parent deadline.
    pub deadline_ms: i64,
    pub max_items: i64,
    pub max_bytes: i64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Receipt {
    pub sequence: i64,
    pub status: Status,
    pub result: Option<Vec<u8>>,
}
impl Receipt {
    fn read(row: &sqlx::postgres::PgRow) -> Result<Self, Error> {
        Ok(Self {
            sequence: row.try_get("operation_seq")?,
            status: Status::parse(row.try_get("outcome")?)?,
            result: row.try_get("response")?,
        })
    }
}

pub enum Admission {
    Inserted(Receipt),
    Replay(Receipt),
}
pub enum Next {
    EmptyOrBusy,
    Expired { sequence: i64 },
    Compute(Box<Claim>),
}

pub struct Claim {
    pub sequence: i64,
    pub epoch: i64,
    pub revision: i64,
    pub caller: String,
    pub operation: String,
    pub input: Vec<u8>,
    pub snapshot: Option<Vec<u8>>,
    binding: (String, String, String, Vec<u8>, Uuid),
}

macro_rules! routed {
    ($method:literal, $args:literal) => {
        concat!(
            "SELECT * FROM parrot_shard.",
            $method,
            "(ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10,",
            $args,
            ")"
        )
    };
}
use routed;

impl Operations<'_> {
    fn query(&self, sql: &'static str) -> Query<'_, Postgres, PgArguments> {
        sqlx::query(sql)
            .bind(self.route.tenant)
            .bind(self.route.application)
            .bind(&self.activation.family)
            .bind(self.route.unit)
            .bind(self.route.version)
            .bind(self.route.layout)
            .bind(&self.activation.group)
            .bind(&self.activation.resource)
            .bind(self.activation.ticket.to_string())
            .bind(self.key)
    }

    /// The result is provisional until the host commits. If commit is ambiguous,
    /// query the same stable identity without changing the operation ID.
    pub async fn accept(
        &self,
        tx: &mut PgTransaction<'_>,
        input: Submission<'_>,
    ) -> Result<Admission, Error> {
        let row = self
            .query(routed!(
                "accept_operation",
                "$11,$12,$13,to_timestamp($14::bigint/1000.0),$15,$16"
            ))
            .bind(input.caller)
            .bind(input.operation)
            .bind(input.canonical_input)
            .bind(input.deadline_ms)
            .bind(input.max_items)
            .bind(input.max_bytes)
            .fetch_one(&mut **tx)
            .await?;
        let receipt = Receipt::read(&row)?;
        Ok(if row.try_get("inserted")? {
            Admission::Inserted(receipt)
        } else {
            Admission::Replay(receipt)
        })
    }

    /// Read after checking the authenticated caller's current read permission.
    pub async fn lookup(
        &self,
        tx: &mut PgTransaction<'_>,
        caller: &str,
        operation: &str,
    ) -> Result<Option<Receipt>, Error> {
        sqlx::query("SELECT * FROM parrot_shard.lookup_operation($1,$2,$3,$4,$5,$6)")
            .bind(self.route.tenant)
            .bind(self.route.application)
            .bind(&self.activation.family)
            .bind(self.key)
            .bind(caller)
            .bind(operation)
            .fetch_optional(&mut **tx)
            .await?
            .as_ref()
            .map(Receipt::read)
            .transpose()
    }

    fn binding(&self) -> (String, String, String, Vec<u8>, Uuid) {
        (
            self.route.tenant.into(),
            self.route.application.into(),
            self.activation.family.clone(),
            self.key.to_vec(),
            self.activation.ticket,
        )
    }

    pub async fn claim(&self, tx: &mut PgTransaction<'_>, lease_ms: i32) -> Result<Next, Error> {
        let Some(row) = self
            .query(routed!("claim_operation", "$11"))
            .bind(lease_ms)
            .fetch_optional(&mut **tx)
            .await?
        else {
            return Ok(Next::EmptyOrBusy);
        };
        let sequence = row.try_get("operation_seq")?;
        match Status::parse(row.try_get("outcome")?)? {
            Status::Expired => Ok(Next::Expired { sequence }),
            Status::Claimed => Ok(Next::Compute(Box::new(Claim {
                sequence,
                epoch: row.try_get("epoch")?,
                revision: row.try_get("input_revision")?,
                caller: row.try_get("caller")?,
                operation: row.try_get("operation_id")?,
                input: row.try_get("input_bytes")?,
                snapshot: row.try_get("state_bytes")?,
                binding: self.binding(),
            }))),
            _ => Err(Error::Protocol("unexpected shard claim state".into())),
        }
    }

    /// Recheck application authorization in this same transaction. The DB also
    /// rechecks the routing version, ticket, entity revision and lease.
    pub async fn complete(
        &self,
        tx: &mut PgTransaction<'_>,
        claim: &Claim,
        snapshot: &[u8],
        response: &[u8],
    ) -> Result<i64, Error> {
        if claim.binding != self.binding() {
            return Err(Error::Protocol(
                "shard claim belongs to another activation or scope".into(),
            ));
        }
        self.query(routed!("complete_operation", "$11,$12,$13,$14,$15"))
            .bind(claim.sequence)
            .bind(claim.epoch)
            .bind(claim.revision)
            .bind(snapshot)
            .bind(response)
            .fetch_one(&mut **tx)
            .await?
            .try_get(0)
    }
}
