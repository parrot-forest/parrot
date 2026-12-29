//! Append-only policy history. The admission lock covers the first publication too.
use super::*;
use parrot_orchestration_core::CapabilityPolicy;
use parrot_orchestration_runtime::{
    AuthorityError, CapabilityAuthority, PolicyScope, PolicySnapshot,
};

#[derive(Clone)]
pub struct PostgresCapabilityAuthority {
    pool: PgPool,
}

type Tx<'a> = Transaction<'a, Postgres>;
type Result<T> = std::result::Result<T, AuthorityError>;

impl PostgresCapabilityAuthority {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    async fn begin(&self) -> Result<Tx<'static>> {
        // The advisory lock may wait for a publication. The subsequent
        // SELECT must see that commit even on repeatable-read pools.
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        Ok(tx)
    }

    pub(super) async fn read_locked(
        tx: &mut Tx<'_>,
        scope: &PolicyScope,
        write: bool,
    ) -> Result<Option<PolicySnapshot>> {
        scope.validate()?;
        let lock = if write {
            "select pg_advisory_xact_lock(hashtextextended($1,471219))"
        } else {
            "select pg_advisory_xact_lock_shared(hashtextextended($1,471219))"
        };
        let key = serde_json::to_string(&[&scope.application, &scope.runtime, &scope.tenant])
            .map_err(|_| AuthorityError::Invalid)?;
        sqlx::query(lock)
            .bind(key)
            .execute(&mut **tx)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let Some(row)=sqlx::query("select revision,version,policy from orchestration_policy_history
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 order by revision desc limit 1")
            .bind(&scope.application).bind(&scope.runtime).bind(&scope.tenant)
            .fetch_optional(&mut **tx).await.map_err(|_|AuthorityError::Unavailable)? else { return Ok(None) };
        let policy: Option<CapabilityPolicy> = row
            .try_get::<Option<serde_json::Value>, _>("policy")
            .map_err(|_| AuthorityError::Invalid)?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| AuthorityError::Invalid)?;
        let version: Option<String> = row
            .try_get("version")
            .map_err(|_| AuthorityError::Invalid)?;
        if let Some(p) = &policy {
            scope.validate_policy(p)?;
        }
        if policy.as_ref().map(|p| &p.policy_version) != version.as_ref() {
            return Err(AuthorityError::Invalid);
        }
        let revision =
            u64::try_from(row.get::<i64, _>("revision")).map_err(|_| AuthorityError::Invalid)?;
        Ok(Some(PolicySnapshot { revision, policy }))
    }

    /// Only a trusted administrative role should have INSERT on policy history.
    /// Publish a new unique version, or append a tombstone with None.
    pub async fn publish(
        &self,
        scope: &PolicyScope,
        expected: u64,
        policy: Option<CapabilityPolicy>,
    ) -> Result<u64> {
        if let Some(p) = &policy {
            scope.validate_policy(p)?;
        }
        let mut tx = self.begin().await?;
        let current = Self::read_locked(&mut tx, scope, true).await?;
        if current.as_ref().map_or(0, |p| p.revision) != expected
            || policy.is_none() && current.as_ref().is_none_or(|p| p.policy.is_none())
        {
            return Err(AuthorityError::Conflict);
        }
        let revision = i64::try_from(expected)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or(AuthorityError::Conflict)?;
        let data = policy
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| AuthorityError::Invalid)?;
        let changed=sqlx::query("insert into orchestration_policy_history(application_id,runtime_id,tenant_id,revision,version,policy)
            values ($1,$2,$3,$4,$5,$6) on conflict do nothing")
            .bind(&scope.application).bind(&scope.runtime).bind(&scope.tenant).bind(revision)
            .bind(policy.as_ref().map(|p|&p.policy_version)).bind(data)
            .execute(&mut *tx).await.map_err(|_|AuthorityError::Unavailable)?.rows_affected();
        if changed != 1 {
            return Err(AuthorityError::Conflict);
        }
        tx.commit().await.map_err(|_| AuthorityError::Unknown)?;
        Ok(revision as u64)
    }
}

#[async_trait]
impl CapabilityAuthority for PostgresCapabilityAuthority {
    fn event_policy_domain(&self) -> Option<parrot_orchestration_runtime::EventPolicyDomain<'_>> {
        Some(parrot_orchestration_runtime::EventPolicyDomain::new(
            self.pool.options(),
        ))
    }

    async fn current(&self, scope: &PolicyScope) -> Result<Option<PolicySnapshot>> {
        let mut tx = self.begin().await?;
        let result = Self::read_locked(&mut tx, scope, false).await?;
        tx.commit().await.map_err(|_| AuthorityError::Unavailable)?;
        Ok(result)
    }
}

impl PostgresAtomicDurableStore {
    /// Build the live authority paired with this journal. All pooled sessions
    /// must use one database and a fixed, trusted search path. Administrative
    /// publication can use a separate pool targeting the same policy history.
    ///
    /// ```no_run
    /// use parrot_orchestration_durable::postgres::PostgresAtomicDurableStore;
    /// use parrot_orchestration_runtime::{AtomicEventStore, CapabilityAuthority};
    /// # fn configure(store: &PostgresAtomicDurableStore) {
    /// let reader = store.capability_authority();
    /// assert!(reader.event_policy_domain() == store.event_policy_domain());
    /// # }
    /// ```
    pub fn capability_authority(&self) -> PostgresCapabilityAuthority {
        PostgresCapabilityAuthority::new(self.pool.clone())
    }

    pub(super) async fn check_event_policy(
        &self,
        tx: &mut Tx<'_>,
        policy: &parrot_orchestration_runtime::EventWritePolicy<'_>,
    ) -> std::result::Result<(), DurableError> {
        let scope = policy.scope;
        if scope.application != self.namespace.application_id
            || scope.runtime != self.namespace.runtime_id
            || scope.tenant != self.namespace.tenant_id
        {
            return Err(DurableError::Fenced);
        }
        // lock_run selected READ COMMITTED. After waiting for a publisher
        // the next statement sees its revision. Keep the shared lock to commit.
        let snapshot = PostgresCapabilityAuthority::read_locked(tx, scope, false)
            .await
            .map_err(|_| DurableError::Fenced)?
            .ok_or(DurableError::Fenced)?;
        let now = sqlx::query_scalar::<_, i64>(
            "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(sql_error)?;
        policy
            .check(&snapshot, db_u64(now, "policy time")?)
            .map_err(|_| DurableError::Fenced)
    }
}
