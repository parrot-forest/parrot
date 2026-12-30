//! PostgreSQL cache for pure decisions and explicitly cacheable provider reads.
//! Always re-admit the principal. Never hold a connection across a provider call.
use super::*;
use parrot_decision_core::{
    DecisionError, DecisionResult, ExternalFactProvider, FactRequest, FactResponse,
};
use ring::hmac;
use serde::de::DeserializeOwned;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

#[derive(Debug, Clone, Serialize)]
pub enum CacheResource {
    Decision {
        version: String,
    },
    Fact {
        provider: String,
        name: String,
        capability: String,
    },
}

impl CacheResource {
    fn key(&self, principal: &str) -> Result<[u8; 32]> {
        let ok = match self {
            Self::Decision { version } => valid(version),
            Self::Fact {
                provider,
                name,
                capability,
            } => valid(provider) && valid(name) && valid(capability),
        };
        if !ok || !valid(principal) {
            return Err(Invalid);
        }
        Ok(hash(&encode(&(
            "decision-cache-access-v1",
            principal,
            self,
        ))?))
    }
}

pub struct CacheRead<T> {
    pub value: T,
    pub hit: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
struct Ticket {
    resource: [u8; 32],
    revision: i64,
    deployment: i64,
}

async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    scope: &str,
    resource: &[u8; 32],
    write: bool,
) -> Result<()> {
    let sql = if write {
        "select pg_advisory_xact_lock(hashtextextended($1,38))"
    } else {
        "select pg_advisory_xact_lock_shared(hashtextextended($1,38))"
    };
    sqlx::query(sql)
        .bind(serde_json::json!([scope, resource]).to_string())
        .execute(&mut **tx)
        .await?;
    Ok(())
}

impl PostgresPolicyStore {
    /// Admin operation. Initial expected revision is zero. Re-enabling an
    /// already enabled resource invalidates its entries and outstanding fills.
    pub async fn revise_cache_access(
        &self,
        principal: &str,
        resource: &CacheResource,
        expected: i64,
        enabled: bool,
    ) -> Result<i64> {
        let access = resource.key(principal)?;
        let next = expected.checked_add(1).filter(|v| *v > 0).ok_or(Invalid)?;
        let mut tx = self.begin().await?;
        lock(&mut tx, &self.scope, &access, true).await?;
        let current = access_row(&mut tx, &self.scope, &access).await?;
        if current.map_or(0, |r| r.0) != expected {
            return Err(Conflict);
        }
        sqlx::query("insert into decision_cache_access(scope,access_key,revision,enabled) values($1,$2,$3,$4)")
            .bind(&self.scope).bind(access.as_slice()).bind(next).bind(enabled).execute(&mut *tx).await?;
        sqlx::query("delete from decision_shared_cache where scope=$1 and access_key=$2")
            .bind(&self.scope)
            .bind(access.as_slice())
            .execute(&mut *tx)
            .await?;
        tx.commit()
            .await
            .map_err(|_| Unknown(format!("cache-access:{principal}:{next}")))?;
        Ok(next)
    }

    pub async fn cache_access(
        &self,
        principal: &str,
        resource: &CacheResource,
    ) -> Result<Option<(i64, bool)>> {
        let access = resource.key(principal)?;
        let mut tx = self.begin().await?;
        let row = access_row(&mut tx, &self.scope, &access).await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Bound each maintenance pass. Readers reject expired or stale records
    /// independently of this cleanup.
    pub async fn purge_shared_cache(&self, limit: i64) -> Result<u64> {
        if !(1..=1024).contains(&limit) {
            return Err(Invalid);
        }
        let n=sqlx::query("with candidates as (
            select c.ctid from decision_shared_cache c join decision_policy_heads p using(scope)
            where scope=$1 and (c.deployment<>p.revision or c.expires_ms<=floor(extract(epoch from statement_timestamp())*1000)::bigint)
            order by c.expires_ms limit $2 for update of c skip locked
        ) delete from decision_shared_cache c using candidates d where c.ctid=d.ctid")
            .bind(&self.scope).bind(limit).execute(&self.pool).await?.rows_affected();
        Ok(n)
    }
}

async fn access_row(
    tx: &mut Transaction<'_, Postgres>,
    scope: &str,
    access: &[u8; 32],
) -> Result<Option<(i64, bool)>> {
    Ok(sqlx::query_as(
        "select revision,enabled from decision_cache_access where scope=$1 and access_key=$2
        order by revision desc limit 1",
    )
    .bind(scope)
    .bind(access.as_slice())
    .fetch_optional(&mut **tx)
    .await?)
}

async fn now(tx: &mut Transaction<'_, Postgres>) -> Result<i64> {
    Ok(
        sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .fetch_one(&mut **tx)
            .await?,
    )
}

/// The host binds an authenticated principal and a cache-only integrity key.
/// Database roles for cache workers must not be able to edit access history.
#[derive(Clone)]
pub struct PostgresDecisionCache {
    store: PostgresPolicyStore,
    principal: String,
    key: hmac::Key,
    ttl_ms: i64,
}

impl PostgresDecisionCache {
    pub fn new(
        store: PostgresPolicyStore,
        principal: &str,
        key: &[u8; 32],
        ttl_ms: u64,
    ) -> Result<Self> {
        if !valid(principal) {
            return Err(Invalid);
        }
        Ok(Self {
            store,
            principal: principal.into(),
            key: hmac::Key::new(hmac::HMAC_SHA256, key),
            ttl_ms: i64::try_from(ttl_ms).map_err(|_| Invalid)?,
        })
    }

    async fn authorize(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        target: &CacheResource,
    ) -> Result<Ticket> {
        let scope = &self.store.scope;
        let plan = self.store.head(tx).await?;
        if plan.disabled {
            return Err(Disabled);
        }
        let resource = target.key(&self.principal)?;
        lock(tx, scope, &resource, false).await?;
        let (revision, true) = access_row(tx, scope, &resource).await?.ok_or(Denied)? else {
            return Err(Denied);
        };
        Ok(Ticket {
            resource,
            revision,
            deployment: plan.revision,
        })
    }

    fn context(
        &self,
        ticket: Ticket,
        key: &[u8; 32],
        expires: i64,
        body: &[u8],
    ) -> Result<Vec<u8>> {
        encode(&(
            "parrot.shared-cache.v1",
            &self.store.scope,
            ticket,
            key,
            expires,
            hash(body),
        ))
    }

    async fn read<T: DeserializeOwned>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ticket: Ticket,
        key: &[u8; 32],
    ) -> Result<Option<T>> {
        if self.ttl_ms == 0 {
            return Ok(None);
        }
        let row: Option<(i64, Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "select expires_ms,body,tag from decision_shared_cache
            where scope=$1 and access_key=$2 and entry_key=$3 and revision=$4 and deployment=$5
              and expires_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&self.store.scope)
        .bind(ticket.resource.as_slice())
        .bind(key.as_slice())
        .bind(ticket.revision)
        .bind(ticket.deployment)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((expires, body, tag)) = row else {
            return Ok(None);
        };
        hmac::verify(&self.key, &self.context(ticket, key, expires, &body)?, &tag)
            .map_err(|_| Untrusted)?;
        serde_json::from_slice(&body).map(Some).map_err(|_| Invalid)
    }

    async fn write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ticket: Ticket,
        key: &[u8; 32],
        value: &impl Serialize,
    ) -> Result<()> {
        if self.ttl_ms == 0 {
            return Ok(());
        }
        let body = encode(value)?;
        let expires = now(tx).await?.checked_add(self.ttl_ms).ok_or(Invalid)?;
        let tag = hmac::sign(&self.key, &self.context(ticket, key, expires, &body)?);
        sqlx::query("insert into decision_shared_cache(scope,access_key,entry_key,revision,deployment,expires_ms,body,tag)
            values($1,$2,$3,$4,$5,$6,$7,$8)
            on conflict(scope,access_key,entry_key) do update set revision=excluded.revision,deployment=excluded.deployment,
            expires_ms=excluded.expires_ms,body=excluded.body,tag=excluded.tag")
            .bind(&self.store.scope).bind(ticket.resource.as_slice()).bind(key.as_slice())
            .bind(ticket.revision).bind(ticket.deployment).bind(expires).bind(body).bind(tag.as_ref())
            .execute(&mut **tx).await?;
        Ok(())
    }

    /// Requires an existing fact-bound run. Recover under the same locks as
    /// the cache lookup, including the active stop switch and the original signature.
    pub async fn evaluate(&self, run: &str, version: &str) -> Result<CacheRead<DecisionResult>> {
        let mut tx = self.store.begin().await?;
        let target = CacheResource::Decision {
            version: version.into(),
        };
        let ticket = self.authorize(&mut tx, &target).await?;
        let (pinned, data) = self
            .store
            .resolve_in(&mut tx, run, false, FactMode::Recover)
            .await?;
        if pinned.event.selection.version != version {
            return Err(Denied);
        }
        let decision = PinnedDecision {
            pinned,
            data: data.ok_or(Invalid)?,
        };
        let key = hash(&encode(&(
            "decision-v1",
            decision.event().package_sha256,
            decision.cache_key().map_err(|_| Invalid)?,
            self.ttl_ms,
        ))?);
        let result = if let Some(value) = self.read::<DecisionResult>(&mut tx, ticket, &key).await?
        {
            if value.explanation.policy_version != version {
                return Err(Invalid);
            }
            let policy = &decision.pinned.policy;
            policy
                .schemas()
                .validate(&policy.compiled().rules().output_schema, &value.output)
                .map_err(|_| Invalid)?;
            CacheRead { value, hit: true }
        } else {
            let value = decision.evaluate().map_err(|_| Invalid)?;
            self.write(&mut tx, ticket, &key, &value).await?;
            CacheRead { value, hit: false }
        };
        tx.commit().await?;
        Ok(result)
    }
}

/// Bind one provider route from trusted deployment configuration. The outer
/// gateway must not cache this adapter's replies or skip its online checks.
pub struct PostgresFactProvider<P> {
    cache: PostgresDecisionCache,
    provider: Arc<P>,
    route: CacheResource,
}

// One monotonic budget covers pool admission, both transactions and the provider.
// Also bound server-side statements: dropping a SQLx future alone does not
// interrupt a statement waiting on a lock.
async fn fact_transaction(
    store: &PostgresPolicyStore,
    until: Instant,
) -> Result<Transaction<'static, Postgres>> {
    let mut tx = store.begin().await?;
    let ms = until.saturating_duration_since(Instant::now()).as_millis();
    if ms == 0 {
        return Err(Invalid);
    }
    if let Ok(limit) = i32::try_from(ms) {
        sqlx::query(
            "select set_config('statement_timeout', least($1::int,
             nullif(extract(epoch from current_setting('statement_timeout')::interval)*1000,0)::int
             )::text, true)",
        )
        .bind(limit)
        .execute(&mut *tx)
        .await?;
    }
    Ok(tx)
}

impl<P: ExternalFactProvider> PostgresFactProvider<P> {
    pub fn new(
        cache: PostgresDecisionCache,
        provider: Arc<P>,
        route: CacheResource,
    ) -> Result<Self> {
        if !matches!(route, CacheResource::Fact { .. }) {
            return Err(Invalid);
        }
        route.key(&cache.principal)?;
        Ok(Self {
            cache,
            provider,
            route,
        })
    }

    pub async fn fetch_shared(
        &self,
        mut req: FactRequest,
    ) -> std::result::Result<CacheRead<FactResponse>, DecisionError> {
        let invalid = || {
            DecisionError::InvalidInput("unavailable fact authorization or invalid request".into())
        };
        let unknown = || DecisionError::OutcomeUnknown {
            operation_id: Some(req.idempotency_key.clone()),
            reason: "external fact outcome requires reconciliation".into(),
            retryable: false,
        };
        if req.tenant_id != self.cache.store.tenant
            || !valid(&req.request_id)
            || !valid(&req.idempotency_key)
            || req.deadline <= req.now_unix_ms
            || !matches!(&self.route,CacheResource::Fact{provider,name,capability}
                if provider==&req.provider && name==&req.fact_name && capability==&req.required_capability)
        {
            return Err(invalid());
        }
        let started = Instant::now();
        let budget = req
            .deadline
            .saturating_sub(req.now_unix_ms.max(crate::now_unix_ms()));
        if budget == 0 {
            return Err(invalid());
        }
        let until = started
            .checked_add(Duration::from_millis(budget))
            .ok_or_else(invalid)?;
        let can_cache = self.provider.allows_gateway_cache() && self.cache.ttl_ms > 0;
        let key = hash(
            &encode(&("external-fact-v1", &req.idempotency_key, self.cache.ttl_ms))
                .map_err(|_| invalid())?,
        );
        let (ticket, cached, until) = timeout_at(until, async {
            let mut tx = fact_transaction(&self.cache.store, until).await?;
            let ticket = self.cache.authorize(&mut tx, &self.route).await?;
            let cached = if can_cache {
                self.cache
                    .read::<FactResponse>(&mut tx, ticket, &key)
                    .await?
            } else {
                None
            };
            if cached.as_ref().is_some_and(|value| !cacheable(value)) {
                return Err(Invalid);
            }
            // Sample after any cache lock wait. Never extend the local deadline
            // when the database clock is behind the caller.
            let sampled = Instant::now();
            let current = u64::try_from(now(&mut tx).await?).map_err(|_| Invalid)?;
            let left = req.deadline.checked_sub(current).ok_or(Invalid)?;
            let end = sampled
                .checked_add(Duration::from_millis(left))
                .ok_or(Invalid)?;
            tx.commit().await?;
            Ok((ticket, cached, until.min(end)))
        })
        .await
        .map_err(|_| invalid())?
        .map_err(|_| invalid())?;
        let remaining = until.saturating_duration_since(Instant::now()).as_millis() as u64;
        req.now_unix_ms = (req.deadline - remaining).max(crate::now_unix_ms());
        if req.now_unix_ms >= req.deadline {
            return Err(invalid());
        }
        if let Some(value) = cached {
            return Ok(CacheRead { hit: true, value });
        }
        let outcome = timeout_at(until, self.provider.fetch(req.clone()))
            .await
            .map_err(|_| unknown())?;
        if Instant::now() >= until || crate::now_unix_ms() >= req.deadline {
            return Err(unknown());
        }
        let value = outcome?;
        timeout_at(
            until,
            self.finish(ticket, &key, &value, can_cache, req.deadline, until),
        )
        .await
        .map_err(|_| unknown())?
        .map_err(|_| unknown())?;
        if Instant::now() >= until || crate::now_unix_ms() >= req.deadline {
            return Err(unknown());
        }
        Ok(CacheRead { hit: false, value })
    }

    async fn finish(
        &self,
        ticket: Ticket,
        key: &[u8; 32],
        value: &FactResponse,
        can_cache: bool,
        deadline: u64,
        until: Instant,
    ) -> Result<()> {
        let mut tx = fact_transaction(&self.cache.store, until).await?;
        let after = self.cache.authorize(&mut tx, &self.route).await?;
        if ticket != after {
            return Err(Denied);
        }
        if value.value.is_some() && !cacheable(value) {
            return Err(Invalid);
        }
        if can_cache && cacheable(value) {
            // Two ordinary reads can miss together. Never replace a different
            // live answer for the same idempotency identity with a late reply.
            sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,39))")
                .bind(serde_json::json!([self.cache.store.scope, ticket.resource, key]).to_string())
                .execute(&mut *tx)
                .await?;
            let existing = self
                .cache
                .read::<FactResponse>(&mut tx, ticket, key)
                .await?;
            if let Some(existing) = existing {
                if &existing != value {
                    return Err(Conflict);
                }
            } else {
                self.cache.write(&mut tx, ticket, key, value).await?;
            }
        }
        if u64::try_from(now(&mut tx).await?).map_err(|_| Invalid)? >= deadline
            || Instant::now() >= until
        {
            return Err(Invalid);
        }
        tx.commit().await?;
        Ok(())
    }
}

fn cacheable(value: &FactResponse) -> bool {
    value.unknown.is_none()
        && valid(&value.source_version)
        && value
            .value
            .as_ref()
            .is_some_and(|v| v.validate(Default::default()).is_ok())
}

#[async_trait::async_trait]
impl<P: ExternalFactProvider> ExternalFactProvider for PostgresFactProvider<P> {
    fn allows_gateway_cache(&self) -> bool {
        false
    }
    async fn fetch(
        &self,
        request: FactRequest,
    ) -> std::result::Result<FactResponse, DecisionError> {
        self.fetch_shared(request).await.map(|r| r.value)
    }
}
