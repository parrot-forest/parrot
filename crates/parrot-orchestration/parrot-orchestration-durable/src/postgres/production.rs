//! Admission for a PostgreSQL-backed production runtime.
use super::*;
use parrot_orchestration_core::BudgetSnapshot;
use parrot_orchestration_runtime::InlineRuntime;

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionConfig {
    pub profile: String,
    pub durable: String,
    pub worker_count: u32,
    pub lease_ttl_ms: u32,
    pub lease_renew_interval_ms: u32,
    pub event_cursor_retention_days: u32,
    pub max_global_concurrency: u32,
    pub max_tenant_concurrency: u32,
}

impl ProductionConfig {
    pub fn validate(&self) -> Result<(), DurableError> {
        if self.profile != "durable-production"
            || self.durable != "postgres"
            || self.worker_count == 0
            || self.lease_renew_interval_ms == 0
            || self.lease_renew_interval_ms > self.lease_ttl_ms / 3
            || self.event_cursor_retention_days == 0
            || self.max_tenant_concurrency == 0
            || self.max_tenant_concurrency > self.max_global_concurrency
        {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn activate(
        &self,
        pool: &PgPool,
        runtime: &InlineRuntime,
        tenant: &str,
    ) -> Result<(), DurableError> {
        self.validate()?;
        runtime
            .validate_production(tenant)
            .await
            .map_err(|e| DurableError::Store(e.to_string()))?;
        let mut tx = pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        let app = runtime.application_id();
        let rt = runtime.runtime_id();
        lock_profile(&mut tx, app, rt, true).await?;
        let stored: Option<serde_json::Value> = sqlx::query_scalar(
            "select config from orchestration_production where application_id=$1 and runtime_id=$2",
        )
        .bind(app)
        .bind(rt)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let config = serde_json::to_value(self).map_err(|_| DurableError::Conflict)?;
        if let Some(existing) = stored {
            if existing != config {
                return Err(DurableError::Conflict);
            }
        } else {
            // Changing an existing namespace in place could strand older runs.
            let occupied: bool=sqlx::query_scalar(
                "select exists(select from orchestration_runs where application_id=$1 and runtime_id=$2)
                   or exists(select from orchestration_leases where application_id=$1 and runtime_id=$2
                       and starts_with(lease_key,$3))")
                .bind(app).bind(rt).bind(RUN_LEASE_PREFIX).fetch_one(&mut *tx).await.map_err(sql_error)?;
            if occupied {
                return Err(DurableError::Conflict);
            }
            sqlx::query("insert into orchestration_production(application_id,runtime_id,config) values ($1,$2,$3)")
                .bind(app).bind(rt).bind(config).execute(&mut *tx).await.map_err(sql_error)?;
        }
        tx.commit().await.map_err(|e| DurableError::Unknown {
            operation_id: format!("production:{app}:{rt}"),
            reason: e.to_string(),
        })
    }
}

pub(super) struct Admission<'a> {
    pub config: &'a ProductionConfig,
    pub budget: Option<&'a BudgetSnapshot>,
    pub parallel: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProductionUsage {
    pub global_slots: u64,
    pub tenant_slots: u64,
    pub owner_runs: u64,
}

// The shared side closes the first-install race with legacy lease and checkpoint writers.
async fn lock_profile(
    tx: &mut Transaction<'_, Postgres>,
    app: &str,
    runtime: &str,
    install: bool,
) -> Result<(), DurableError> {
    let sql = if install {
        "select pg_advisory_xact_lock(hashtextextended($1, 782330))"
    } else {
        "select pg_advisory_xact_lock_shared(hashtextextended($1, 782330))"
    };
    sqlx::query(sql)
        .bind(serde_json::to_string(&(app, runtime)).map_err(|_| DurableError::Conflict)?)
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?;
    Ok(())
}

impl PostgresAtomicDurableStore {
    pub(super) async fn production_enabled(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<bool, DurableError> {
        let ns = &self.namespace;
        lock_profile(tx, &ns.application_id, &ns.runtime_id, false).await?;
        sqlx::query_scalar("select exists(select from orchestration_production where application_id=$1 and runtime_id=$2)")
            .bind(&ns.application_id).bind(&ns.runtime_id).fetch_one(&mut **tx).await.map_err(sql_error)
    }

    async fn usage(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        owner: &str,
        lock: bool,
    ) -> Result<ProductionUsage, DurableError> {
        // Include rows with an uncommitted renewal before testing expiry. A
        // snapshot of the old expiration alone could admit a competing writer.
        let clause = if lock { "for update" } else { "" };
        let sql=format!("with held as materialized (
                select tenant_id,owner,reserved_slots,expires_unix_ms from orchestration_leases
                where application_id=$1 and runtime_id=$2 and reserved_slots>0 {clause}
            ) select coalesce(sum(reserved_slots),0)::bigint,
                coalesce(sum(reserved_slots) filter(where tenant_id=$3),0)::bigint,
                count(*) filter(where owner=$4)
              from held where expires_unix_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint");
        let ns = &self.namespace;
        let (global, tenant, workers): (i64, i64, i64) = sqlx::query_as(&sql)
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(owner)
            .fetch_one(&mut **tx)
            .await
            .map_err(sql_error)?;
        Ok(ProductionUsage {
            global_slots: db_u64(global, "global slots")?,
            tenant_slots: db_u64(tenant, "tenant slots")?,
            owner_runs: db_u64(workers, "owner runs")?,
        })
    }

    /// Observational snapshot. Admission always rechecks capacity in the lease transaction.
    pub async fn production_usage(&self, owner: &str) -> Result<ProductionUsage, DurableError> {
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        if !self.production_enabled(&mut tx).await? {
            return Err(DurableError::Conflict);
        }
        let usage = self.usage(&mut tx, owner, false).await?;
        tx.commit().await.map_err(sql_error)?;
        Ok(usage)
    }

    pub(super) async fn admit_slots(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        owner: &str,
        request: Admission<'_>,
    ) -> Result<Option<i64>, DurableError> {
        let ns = &self.namespace;
        let config = request.config;
        let pinned:Option<serde_json::Value>=sqlx::query_scalar(
            "select config from orchestration_production where application_id=$1 and runtime_id=$2 for update")
            .bind(&ns.application_id).bind(&ns.runtime_id).fetch_optional(&mut **tx).await.map_err(sql_error)?;
        if pinned != Some(serde_json::to_value(config).map_err(|_| DurableError::Conflict)?) {
            return Err(DurableError::Fenced);
        }
        let restored;
        let budget = if let Some(b) = request.budget {
            b
        } else {
            let json: serde_json::Value = sqlx::query_scalar(
                "select checkpoint->'admission'->'budget' from orchestration_runs
                  where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&ns.run_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(sql_error)?;
            restored = serde_json::from_value::<BudgetSnapshot>(json)
                .map_err(|_| DurableError::Conflict)?;
            &restored
        };
        let width = budget
            .max_concurrency
            .checked_sub(budget.active_concurrency)
            .filter(|n| *n > 0)
            .ok_or(DurableError::Conflict)?;
        let slots = if request.parallel {
            u64::from(width)
        } else {
            1
        };
        let usage = self.usage(tx, owner, true).await?;
        if usage.owner_runs >= u64::from(config.worker_count)
            || usage.global_slots + slots > u64::from(config.max_global_concurrency)
            || usage.tenant_slots + slots > u64::from(config.max_tenant_concurrency)
        {
            return Ok(None);
        }
        Ok(Some(slots as i64))
    }
}
