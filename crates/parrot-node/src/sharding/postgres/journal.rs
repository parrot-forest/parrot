// SPDX-License-Identifier: AGPL-3.0-only
//! Shared migration journals for trusted controllers. The journal coordinates
//! plan transitions. Application writes still require their own routing gate.

use super::super::{error, segment, ActorResult, ShardMigrationPlan, ShardMigrationStore};
use sqlx::PgPool;

/// One journal per (tenant, application, family), backed by migration 009.
/// On an ambiguous write failure reload before deciding how to resume.
#[derive(Clone)]
pub struct PostgresShardMigrationStore {
    pool: PgPool,
    tenant: String,
    application: String,
}

impl PostgresShardMigrationStore {
    pub fn new(
        pool: PgPool,
        tenant: impl Into<String>,
        application: impl Into<String>,
    ) -> ActorResult<Self> {
        let tenant = tenant.into();
        let application = application.into();
        if [&tenant, &application]
            .iter()
            .any(|s| !(1..=256).contains(&s.len()) || s.as_bytes().contains(&0))
        {
            return Err(error("invalid migration journal namespace"));
        }
        Ok(Self {
            pool,
            tenant,
            application,
        })
    }

    async fn read(&self, family: &str) -> ActorResult<Option<(ShardMigrationPlan, Vec<u8>)>> {
        if !segment(family, 64) {
            return Err(error("invalid migration journal family"));
        }
        let bytes: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT parrot_shard.read_migration_journal($1,$2,$3)")
                .bind(&self.tenant)
                .bind(&self.application)
                .bind(family)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| error(format!("read migration journal: {e}")))?;
        let Some(bytes) = bytes else { return Ok(None) };
        let plan: ShardMigrationPlan = serde_json::from_slice(&bytes)
            .map_err(|e| error(format!("decode migration journal: {e}")))?;
        plan.validate()?;
        if plan.family != family {
            return Err(error(
                "migration journal family does not match database key",
            ));
        }
        Ok(Some((plan, bytes)))
    }

    async fn write(&self, previous: Option<Vec<u8>>, plan: &ShardMigrationPlan) -> ActorResult<()> {
        let bytes = serde_json::to_vec(plan)
            .map_err(|e| error(format!("encode migration journal: {e}")))?;
        let changed: bool =
            sqlx::query_scalar("SELECT parrot_shard.compare_migration_journal($1,$2,$3,$4,$5)")
                .bind(&self.tenant)
                .bind(&self.application)
                .bind(&plan.family)
                .bind(previous)
                .bind(bytes)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| {
                    error(format!(
                        "migration journal write uncertain, reload before retry: {e}"
                    ))
                })?;
        if !changed {
            return Err(error("stale shard migration journal compare-and-save"));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ShardMigrationStore for PostgresShardMigrationStore {
    async fn load(&self, family: &str) -> ActorResult<Option<ShardMigrationPlan>> {
        Ok(self.read(family).await?.map(|(plan, _)| plan))
    }

    async fn save(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        let current = self.read(&plan.family).await?;
        let previous = current.as_ref().map(|(old, _)| old);
        if previous == Some(plan) {
            return Ok(());
        }
        plan.check_initial(previous)?;
        self.write(current.map(|(_, bytes)| bytes), plan).await
    }

    async fn create(&self, plan: &ShardMigrationPlan) -> ActorResult<()> {
        self.save(plan).await
    }

    async fn compare_and_save(
        &self,
        expected: &ShardMigrationPlan,
        next: &ShardMigrationPlan,
    ) -> ActorResult<()> {
        expected.check_successor(next)?;
        let (plan, bytes) = self
            .read(&expected.family)
            .await?
            .ok_or_else(|| error("missing shard migration journal for compare-and-save"))?;
        if plan != *expected {
            return Err(error("stale shard migration journal compare-and-save"));
        }
        self.write(Some(bytes), next).await
    }
}
