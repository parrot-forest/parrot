// SPDX-License-Identifier: AGPL-3.0-only
//! Two-transaction handoff for one logical unit in a shared PostgreSQL database.
use super::*;
use crate::sharding::{migration::snapshot_manifest, ShardMigrationLimiter};
use std::collections::HashSet;

/// A consistent view of all entities in a unit and the last committed sequence.
pub struct PostgresHandoffBatch {
    pub watermark: i64,
    pub snapshots: Vec<ShardMigrationSnapshot>,
}

/// The host owns the business schema. Both callbacks must use only the supplied
/// transaction. Put external effects in a transactional outbox. Keep the work
/// bounded since competing writes wait for the route lock.
#[async_trait]
pub trait PostgresHandoffState: Send + Sync {
    async fn capture(
        &self,
        tx: &mut PgTransaction<'_>,
        source: &SnapshotRoute,
        target_layout: i64,
    ) -> ActorResult<PostgresHandoffBatch>;

    /// Return the watermark actually restored, including any inbox/outbox state.
    async fn restore(
        &self,
        tx: &mut PgTransaction<'_>,
        target: &SnapshotRoute,
        batch: &PostgresHandoffBatch,
    ) -> ActorResult<i64>;
}

/// Only committed boundaries are reported. A repeated call after restoration
/// returns the same outcome without invoking either callback.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum PostgresHandoffStep {
    Sealed { watermark: i64 },
    Restored { watermark: i64 },
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u8,
    source: (i64, String, String),
    target: (i64, String, String),
    watermark: i64,
    keys: Vec<String>,
    payload_bytes: u64,
    digest: [u8; 32],
}

fn identity(route: &SnapshotRoute) -> (i64, String, String) {
    (
        route.layout,
        route.directory_group.clone(),
        route.resource.clone(),
    )
}

fn db(e: Error) -> crate::sharding::ActorError {
    error(format!("PostgreSQL shard handoff: {e}"))
}

impl PostgresShardMigrationSnapshotStore {
    /// Advance one durable boundary using migration 011 and a dedicated,
    /// trusted controller role. The target version is the source version + 3
    /// (freeze, seal, activate). Re-enter on the primary after an uncertain
    /// commit with the same logical routes and current Directory tickets.
    /// Apply a host deadline to the future and a lock timeout to the pool.
    pub async fn advance_handoff(
        &self,
        state: &dyn PostgresHandoffState,
        limiter: &ShardMigrationLimiter,
    ) -> ActorResult<PostgresHandoffStep> {
        let _permit = limiter.enter()?;
        let src = &self.source;
        let dst = &self.target;
        if src.gate_version.checked_add(3) != Some(dst.gate_version) {
            return Err(error("invalid handoff gate sequence"));
        }
        let mut tx = self.pool.begin().await.map_err(db)?;
        let row = sqlx::query("SELECT * FROM parrot_shard.lock_handoff($1,$2,$3,$4)")
            .bind(&src.tenant)
            .bind(&src.application)
            .bind(&src.family)
            .bind(&src.unit)
            .fetch_one(&mut *tx)
            .await
            .map_err(db)?;
        let version: i64 = row.try_get("version").map_err(db)?;
        let phase: &str = row.try_get("phase").map_err(db)?;
        let watermark: i64 = row.try_get("watermark").map_err(db)?;
        let result = if version == src.gate_version && phase == "active" {
            self.capture_handoff(&mut tx, state, limiter, watermark)
                .await?
        } else {
            self.resume_handoff(&mut tx, state, limiter, &row).await?
        };
        tx.commit().await.map_err(|e| {
            error(format!(
                "uncertain handoff commit, reconcile on the primary: {e}"
            ))
        })?;
        Ok(result)
    }

    async fn capture_handoff(
        &self,
        tx: &mut PgTransaction<'_>,
        state: &dyn PostgresHandoffState,
        limiter: &ShardMigrationLimiter,
        previous: i64,
    ) -> ActorResult<PostgresHandoffStep> {
        let src = &self.source;
        self.routing_gate()?
            .require_route_tx(
                tx,
                src.gate_version,
                src.layout,
                &src.directory_group,
                &src.resource,
                src.ticket,
            )
            .await?;
        let PostgresHandoffBatch {
            watermark,
            snapshots,
        } = state.capture(tx, src, self.target.layout).await?;
        if watermark < previous {
            return Err(error("handoff source watermark regressed"));
        }
        let mut unique = HashSet::new();
        for snapshot in &snapshots {
            self.validate_snapshot(snapshot)?;
            if !unique.insert(&snapshot.key) {
                return Err(error("duplicate entity in handoff"));
            }
        }
        let payload_bytes = limiter.bytes(&snapshots)?;
        let manifest = Manifest {
            version: 1,
            source: identity(src),
            target: identity(&self.target),
            watermark,
            keys: snapshots.iter().map(|s| s.key.clone()).collect(),
            payload_bytes,
            digest: snapshot_manifest(&snapshots),
        };
        let body = serde_json::to_vec(&manifest).map_err(|e| error(e.to_string()))?;
        limiter.try_charge_bytes(payload_bytes.saturating_add(body.len() as u64))?;
        for snapshot in &snapshots {
            self.transfer_tx(tx, snapshot).await.map_err(db)?;
        }
        Self::route_params(
            src,
            sqlx::query(
                "SELECT parrot_shard.seal_handoff(
                ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10,$11)",
            ),
        )
        .bind(watermark)
        .bind(body)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
        Ok(PostgresHandoffStep::Sealed { watermark })
    }

    async fn resume_handoff(
        &self,
        tx: &mut PgTransaction<'_>,
        state: &dyn PostgresHandoffState,
        limiter: &ShardMigrationLimiter,
        row: &PgRow,
    ) -> ActorResult<PostgresHandoffStep> {
        let dst = &self.target;
        let src = &self.source;
        let version: i64 = row.try_get("version").map_err(db)?;
        let phase: &str = row.try_get("phase").map_err(db)?;
        let watermark: i64 = row.try_get("watermark").map_err(db)?;
        if row.try_get::<Option<i64>, _>("source_gate").map_err(db)? != Some(src.gate_version) {
            return Err(error("missing or obsolete handoff"));
        }
        let body: &[u8] = row.try_get("manifest").map_err(db)?;
        let manifest: Manifest = serde_json::from_slice(body).map_err(|e| error(e.to_string()))?;
        if manifest.version != 1
            || manifest.source != identity(src)
            || manifest.target != identity(dst)
            || manifest.watermark != watermark
        {
            return Err(error("handoff manifest does not match routes or watermark"));
        }
        if row.try_get::<bool, _>("restored").map_err(db)? {
            self.routing_gate()?
                .require_route_tx(
                    tx,
                    dst.gate_version,
                    dst.layout,
                    &dst.directory_group,
                    &dst.resource,
                    dst.ticket,
                )
                .await?;
            return Ok(PostgresHandoffStep::Restored { watermark });
        }
        if phase != "sealed" || version != dst.gate_version - 1 {
            return Err(error("source route was not sealed by this handoff"));
        }
        limiter.try_charge_bytes(manifest.payload_bytes.saturating_add(body.len() as u64))?;
        Self::route_params(
            dst,
            sqlx::query(
                "SELECT parrot_shard.open_handoff_target(
                ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10,$11)",
            ),
        )
        .bind(watermark)
        .bind(body)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
        let mut snapshots = Vec::with_capacity(manifest.keys.len());
        let mut remaining = manifest.payload_bytes;
        for key in manifest.keys {
            let snapshot = self.acquire_tx(tx, &key).await.map_err(db)?;
            remaining = remaining
                .checked_sub(snapshot.payload.len() as u64)
                .ok_or_else(|| error("handoff exceeds declared bytes"))?;
            snapshots.push(snapshot);
        }
        if remaining != 0 || snapshot_manifest(&snapshots) != manifest.digest {
            return Err(error("handoff snapshot manifest mismatch"));
        }
        let batch = PostgresHandoffBatch {
            watermark,
            snapshots,
        };
        if state.restore(tx, dst, &batch).await? != watermark {
            return Err(error("restored handoff watermark mismatch"));
        }
        Ok(PostgresHandoffStep::Restored { watermark })
    }
}
