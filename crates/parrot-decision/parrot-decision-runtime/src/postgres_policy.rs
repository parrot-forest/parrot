//! Signed PostgreSQL deployments for Decision. Scope comes from the authenticated
//! host. Only public keys and trusted schema validators enter the runtime.
use parrot_decision_core::{
    ConflictStrategy, DecisionPolicyRegistry, PolicyExample, PolicyRollout, PolicySelection,
    PolicyStatus, RolloutTarget, RuleSet, VerifiedPolicy,
};
use parrot_orchestration_core::SchemaRegistry;
use ring::{
    digest::{digest, SHA256},
    signature::{UnparsedPublicKey, ED25519},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::{collections::BTreeMap, sync::Arc};
use thiserror::Error;
mod facts;
mod shared_cache;
use facts::FactMode;
pub use facts::PinnedDecision;
pub use shared_cache::{CacheRead, CacheResource, PostgresDecisionCache, PostgresFactProvider};

/// Apply as a migration. Grant workers SELECT and selection INSERT. Grant
/// publishers INSERT and head UPDATE, never UPDATE on immutable rows.
pub const POLICY_SCHEMA: &str = r#"
create table if not exists decision_policy_heads(
 scope text primary key, revision bigint not null check(revision>=0)
);
create table if not exists decision_policy_packages(
 scope text not null, version text not null, body bytea not null,
 primary key(scope,version)
);
create table if not exists decision_policy_deployments(
 scope text not null, revision bigint not null check(revision>0), change_id text not null,
 body bytea not null, signature bytea not null check(octet_length(signature)=64),
 created_at timestamptz not null default clock_timestamp(),
 primary key(scope,revision),unique(scope,change_id)
);
create table if not exists decision_policy_selected(
 scope text not null, run_id text not null, revision bigint not null, body bytea not null,
 recorded_at timestamptz not null default clock_timestamp(),
 primary key(scope,run_id),foreign key(scope,revision) references decision_policy_deployments(scope,revision)
);
create table if not exists decision_fact_snapshots(
 tenant text not null, application text not null, snapshot_id text not null,
 digest text not null, body bytea not null,
 primary key(tenant,application,snapshot_id)
);
create table if not exists decision_cache_access(
 scope text not null, access_key bytea not null, revision bigint not null check(revision>0),
 enabled boolean not null, recorded_at timestamptz not null default clock_timestamp(),
 primary key(scope,access_key,revision)
);
create table if not exists decision_shared_cache(
 scope text not null, access_key bytea not null, entry_key bytea not null,
 revision bigint not null, deployment bigint not null, expires_ms bigint not null,
 body bytea not null, tag bytea not null check(octet_length(tag)=32),
 primary key(scope,access_key,entry_key),
 foreign key(scope,access_key,revision) references decision_cache_access(scope,access_key,revision)
);
create index if not exists decision_shared_cache_expiry on decision_shared_cache(scope,expires_ms);
"#;

#[derive(Debug, Error)]
pub enum PolicyStoreError {
    #[error("policy revision or immutable version conflict")]
    Conflict,
    #[error("missing, malformed or mismatched policy evidence")]
    Invalid,
    #[error("invalid signature or untrusted policy key")]
    Untrusted,
    #[error("policy is disabled")]
    Disabled,
    #[error("shared cache access denied or revoked")]
    Denied,
    #[error("policy not deployed")]
    Missing,
    #[error("policy storage unavailable")]
    Storage,
    #[error("commit outcome unknown for {0}")]
    Unknown(String),
}
use PolicyStoreError::*;
type Result<T> = std::result::Result<T, PolicyStoreError>;
impl From<sqlx::Error> for PolicyStoreError {
    fn from(e: sqlx::Error) -> Self {
        if e.as_database_error()
            .is_some_and(|e| e.is_unique_violation())
        {
            Conflict
        } else {
            Storage
        }
    }
}

fn valid(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control)
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Invalid)?;
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(Invalid);
    }
    Ok(bytes)
}
fn hash(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes).as_ref().try_into().unwrap()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyPackage {
    pub rules: RuleSet,
    pub strategy: ConflictStrategy,
    pub examples: Vec<PolicyExample>,
}
impl PolicyPackage {
    pub fn bind(&self, status: PolicyStatus) -> Result<VersionBinding> {
        Ok(VersionBinding {
            status,
            package_sha256: hash(&encode(self)?),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionBinding {
    pub status: PolicyStatus,
    pub package_sha256: [u8; 32],
}

/// Signed, complete desired state. Rolling back is a new revision. Omitted
/// versions remain immutable and can still resume previously admitted runs.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyDeployment {
    pub revision: i64,
    pub change_id: String,
    pub author: String,
    pub key_id: String,
    pub versions: BTreeMap<String, VersionBinding>,
    pub rollout: PolicyRollout,
    pub disabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionPolicySelected {
    pub tenant: String,
    pub application: String,
    pub run_id: String,
    pub revision: i64,
    pub selection: PolicySelection,
    pub package_sha256: [u8; 32],
}

pub struct PinnedPolicy {
    pub event: DecisionPolicySelected,
    pub policy: VerifiedPolicy,
}
impl PinnedPolicy {
    pub fn executor(&self) -> crate::DecisionNodeExecutor {
        crate::DecisionNodeExecutor::from_verified(&self.policy)
    }
}

type CompiledSnapshot = Option<([u8; 32], DecisionPolicyRegistry)>;

#[derive(Clone)]
pub struct PostgresPolicyStore {
    pool: PgPool,
    tenant: String,
    application: String,
    policy: String,
    scope: String,
    keys: Arc<BTreeMap<String, [u8; 32]>>,
    schemas: Arc<SchemaRegistry>,
    cached: Arc<tokio::sync::Mutex<CompiledSnapshot>>,
}

impl PostgresPolicyStore {
    // A lock can block behind a deployment or revocation. The statement
    // after it must see that commit even on repeatable-read connections.
    async fn begin(&self) -> Result<Transaction<'static, Postgres>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub fn new(
        pool: PgPool,
        tenant: &str,
        application: &str,
        policy: &str,
        keys: BTreeMap<String, [u8; 32]>,
        schemas: Arc<SchemaRegistry>,
    ) -> Result<Self> {
        if ![tenant, application, policy].iter().all(|s| valid(s))
            || keys.is_empty()
            || keys.keys().any(|s| !valid(s))
        {
            return Err(Invalid);
        }
        let scope = serde_json::to_string(&(tenant, application, policy)).map_err(|_| Invalid)?;
        Ok(Self {
            pool,
            tenant: tenant.into(),
            application: application.into(),
            policy: policy.into(),
            scope,
            keys: Arc::new(keys),
            schemas,
            cached: Default::default(),
        })
    }

    /// Sign exactly these bytes with the publishing key outside the worker.
    pub fn signing_bytes(&self, plan: &PolicyDeployment) -> Result<Vec<u8>> {
        let target = &plan.rollout.target;
        if plan.revision < 1
            || !valid(&plan.change_id)
            || !valid(&plan.author)
            || !valid(&plan.key_id)
            || !valid(&plan.rollout.salt)
            || plan.rollout.policy_id != self.policy
            || plan.versions.len() > 1024
            || plan.versions.keys().any(|v| !valid(v))
            || plan
                .versions
                .values()
                .filter(|v| v.status == PolicyStatus::Active)
                .count()
                != 1
            || !plan
                .versions
                .get(&plan.rollout.version)
                .is_some_and(|b| matches!(b.status, PolicyStatus::Canary | PolicyStatus::Active))
            || match target {
                RolloutTarget::Tenant(t) | RolloutTarget::Application(t) => !valid(t),
                RolloutTarget::Percentage(p) => *p > 100,
                RolloutTarget::Allowlist(a) => a.iter().any(|(t, a)| !valid(t) || !valid(a)),
            }
        {
            return Err(Invalid);
        }
        encode(&("parrot-decision-deployment-v1", &self.scope, plan))
    }

    fn verify(&self, plan: &PolicyDeployment, signature: &[u8]) -> Result<()> {
        let key = self.keys.get(&plan.key_id).ok_or(Untrusted)?;
        UnparsedPublicKey::new(&ED25519, key)
            .verify(&self.signing_bytes(plan)?, signature)
            .map_err(|_| Untrusted)
    }

    async fn load_plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        revision: i64,
    ) -> Result<PolicyDeployment> {
        let row=sqlx::query("select change_id,body,signature from decision_policy_deployments where scope=$1 and revision=$2")
            .bind(&self.scope).bind(revision).fetch_optional(&mut **tx).await?.ok_or(Invalid)?;
        let bytes: Vec<u8> = row.try_get("body")?;
        let plan: PolicyDeployment = serde_json::from_slice(&bytes).map_err(|_| Invalid)?;
        if plan.revision != revision
            || plan.change_id != row.try_get::<String, _>("change_id")?
            || encode(&plan)? != bytes
        {
            return Err(Invalid);
        }
        self.verify(&plan, &row.try_get::<Vec<u8>, _>("signature")?)?;
        Ok(plan)
    }

    async fn package(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        version: &str,
        binding: &VersionBinding,
    ) -> Result<PolicyPackage> {
        let body: Vec<u8> = sqlx::query_scalar(
            "select body from decision_policy_packages where scope=$1 and version=$2",
        )
        .bind(&self.scope)
        .bind(version)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Invalid)?;
        if hash(&body) != binding.package_sha256 {
            return Err(Invalid);
        }
        let package: PolicyPackage = serde_json::from_slice(&body).map_err(|_| Invalid)?;
        if package.rules.id != self.policy
            || package.rules.version != version
            || encode(&package)? != body
        {
            return Err(Invalid);
        }
        Ok(package)
    }

    async fn compile(
        &self,
        packages: Vec<(PolicyStatus, PolicyPackage)>,
    ) -> Result<DecisionPolicyRegistry> {
        let schemas = self.schemas.clone();
        tokio::task::spawn_blocking(move || {
            let registry = DecisionPolicyRegistry::production();
            for (status, p) in packages {
                registry
                    .register_verified(p.rules, status, p.strategy, &schemas, &p.examples)
                    .map_err(|_| Invalid)?;
            }
            Ok(registry)
        })
        .await
        .map_err(|_| Storage)?
    }

    /// Compare against revision - 1 and commit the packages, signed deployment
    /// and current pointer together. Retry an ambiguous commit with identical input.
    pub async fn publish(
        &self,
        plan: &PolicyDeployment,
        signature: &[u8],
        packages: &[PolicyPackage],
    ) -> Result<()> {
        self.verify(plan, signature)?;
        let mut supplied = BTreeMap::new();
        for package in packages {
            let version = &package.rules.version;
            let bytes = encode(package)?;
            if package.rules.id != self.policy
                || plan
                    .versions
                    .get(version)
                    .is_none_or(|b| b.package_sha256 != hash(&bytes))
                || supplied.insert(version, bytes).is_some()
            {
                return Err(Invalid);
            }
        }
        let mut tx = self.begin().await?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,37))")
            .bind(&self.scope)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "insert into decision_policy_heads(scope,revision) values($1,0) on conflict do nothing",
        )
        .bind(&self.scope)
        .execute(&mut *tx)
        .await?;
        let current: i64 = sqlx::query_scalar(
            "select revision from decision_policy_heads where scope=$1 for update",
        )
        .bind(&self.scope)
        .fetch_one(&mut *tx)
        .await?;
        if current == plan.revision {
            let existing = self.load_plan(&mut tx, current).await?;
            if encode(&existing)? == encode(plan)? {
                return Ok(());
            }
            return Err(Conflict);
        }
        if current != plan.revision - 1 {
            return Err(Conflict);
        }
        if plan.disabled {
            // A damaged package must never prevent a signed emergency stop.
            let prior = self.load_plan(&mut tx, current).await?;
            if prior.versions != plan.versions
                || prior.rollout != plan.rollout
                || !supplied.is_empty()
            {
                return Err(Invalid);
            }
        } else {
            for (version, body) in supplied {
                sqlx::query("insert into decision_policy_packages(scope,version,body) values($1,$2,$3) on conflict do nothing")
                    .bind(&self.scope).bind(version).bind(body).execute(&mut *tx).await?;
            }
            for (version, binding) in &plan.versions {
                let package = self.package(&mut tx, version, binding).await?;
                self.compile(vec![(binding.status, package)]).await?;
            }
        }
        sqlx::query("insert into decision_policy_deployments(scope,revision,change_id,body,signature) values($1,$2,$3,$4,$5)")
            .bind(&self.scope).bind(plan.revision).bind(&plan.change_id).bind(encode(plan)?).bind(signature).execute(&mut *tx).await?;
        let n = sqlx::query(
            "update decision_policy_heads set revision=$2 where scope=$1 and revision=$3",
        )
        .bind(&self.scope)
        .bind(plan.revision)
        .bind(current)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if n != 1 {
            return Err(Conflict);
        }
        tx.commit()
            .await
            .map_err(|_| Unknown(plan.change_id.clone()))
    }

    async fn head(&self, tx: &mut Transaction<'_, Postgres>) -> Result<PolicyDeployment> {
        sqlx::query("select pg_advisory_xact_lock_shared(hashtextextended($1,37))")
            .bind(&self.scope)
            .execute(&mut **tx)
            .await?;
        let revision: i64 =
            sqlx::query_scalar("select revision from decision_policy_heads where scope=$1")
                .bind(&self.scope)
                .fetch_optional(&mut **tx)
                .await?
                .ok_or(Missing)?;
        self.load_plan(tx, revision).await
    }

    /// Return the latest verified plan, including the emergency stop flag.
    pub async fn current(&self) -> Result<PolicyDeployment> {
        let mut tx = self.begin().await?;
        let head = self.head(&mut tx).await?;
        tx.commit().await?;
        Ok(head)
    }

    /// Admit a new run, or restore its original signed selection on retry.
    pub async fn admit(&self, run: &str) -> Result<PinnedPolicy> {
        self.resolve(run, true, FactMode::Unbound)
            .await
            .map(|(policy, _)| policy)
    }

    /// Recovery is read-only. A missing selection never selects today's policy.
    pub async fn recover(&self, run: &str) -> Result<PinnedPolicy> {
        self.resolve(run, false, FactMode::Unbound)
            .await
            .map(|(policy, _)| policy)
    }

    async fn resolve(
        &self,
        run: &str,
        create: bool,
        mode: FactMode<'_>,
    ) -> Result<(PinnedPolicy, Option<facts::Data>)> {
        let mut tx = self.begin().await?;
        let result = self.resolve_in(&mut tx, run, create, mode).await?;
        tx.commit().await.map_err(|_| Unknown(run.into()))?;
        Ok(result)
    }

    async fn resolve_in(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
        create: bool,
        mode: FactMode<'_>,
    ) -> Result<(PinnedPolicy, Option<facts::Data>)> {
        if !valid(run) {
            return Err(Invalid);
        }
        let head = self.head(tx).await?;
        if head.disabled {
            return Err(Disabled);
        }
        let row = sqlx::query(
            "select revision,body from decision_policy_selected where scope=$1 and run_id=$2",
        )
        .bind(&self.scope)
        .bind(run)
        .fetch_optional(&mut **tx)
        .await?;
        let (plan, saved) = match row {
            Some(row) => {
                let rev: i64 = row.try_get("revision")?;
                if rev > head.revision {
                    return Err(Invalid);
                }
                let plan = if rev == head.revision {
                    head
                } else {
                    self.load_plan(tx, rev).await?
                };
                (plan, Some(row.try_get::<Vec<u8>, _>("body")?))
            }
            None if create => (head, None),
            None => return Err(Missing),
        };
        if plan.disabled {
            return Err(Invalid);
        }
        let mut packages = Vec::with_capacity(2);
        for (version, binding) in &plan.versions {
            if binding.status == PolicyStatus::Active || version == &plan.rollout.version {
                packages.push((binding.status, self.package(tx, version, binding).await?));
            }
        }
        // Cache the compiled evaluator only. Re-read and verify persisted
        // packages, signatures and the stop switch even on a cache hit.
        let key = hash(&encode(&plan)?);
        let mut cache = self.cached.lock().await;
        let registry = match cache.as_ref() {
            Some((digest, snapshot)) if *digest == key => snapshot.clone(),
            _ => {
                let snapshot = self.compile(packages).await?;
                *cache = Some((key, snapshot.clone()));
                snapshot
            }
        };
        drop(cache);
        let selection = registry
            .select(&self.policy, &self.tenant, &self.application, &plan.rollout)
            .map_err(|_| Invalid)?;
        let policy = registry
            .admit_verified(&self.tenant, &self.application, &plan.rollout, &selection)
            .map_err(|_| Invalid)?;
        let package_sha256 = plan
            .versions
            .get(&selection.version)
            .ok_or(Invalid)?
            .package_sha256;
        let event = DecisionPolicySelected {
            tenant: self.tenant.clone(),
            application: self.application.clone(),
            run_id: run.into(),
            revision: plan.revision,
            selection,
            package_sha256,
        };
        let pinned = PinnedPolicy { event, policy };
        let (body, data) = self.bind_facts(tx, &pinned, mode, saved.as_deref()).await?;
        if let Some(bytes) = saved {
            if body != bytes {
                return Err(Invalid);
            }
        } else {
            let n = sqlx::query(
                "insert into decision_policy_selected(scope,run_id,revision,body)
                values($1,$2,$3,$4) on conflict do nothing",
            )
            .bind(&self.scope)
            .bind(run)
            .bind(plan.revision)
            .bind(&body)
            .execute(&mut **tx)
            .await?
            .rows_affected();
            if n == 0 {
                let winner:(i64,Vec<u8>)=sqlx::query_as("select revision,body from decision_policy_selected where scope=$1 and run_id=$2")
                    .bind(&self.scope).bind(run).fetch_one(&mut **tx).await?;
                if winner != (plan.revision, body) {
                    return Err(Conflict);
                }
            }
        }
        Ok((pinned, data))
    }
}
