//! A deployment owns one lifetime budget. All writers use the same row lock
//! before admission or release. Never hold a transaction over a provider call.
use super::{label, Account, ModelRequest, ProviderError, ProviderRouter, Run};
use crate::{ProviderRegistry, RoutePolicy, Usage};
use parrot_agent_core::{UsageBudget, UsageTotals};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{types::Json, PgPool, Postgres, Transaction};
use std::sync::Arc;

type Result<T> = std::result::Result<T, ProviderError>;
type Tx<'a> = Transaction<'a, Postgres>;

/// Apply once before connecting routers. Never reset a live scope.
pub const PROVIDER_USAGE_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS parrot_provider_budgets (
    scope text PRIMARY KEY,
    policy jsonb NOT NULL,
    allocated jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS parrot_provider_attempts (
    scope text NOT NULL REFERENCES parrot_provider_budgets(scope),
    operation bytea NOT NULL,
    attempt bigint NOT NULL CHECK(attempt > 0),
    account bytea NOT NULL,
    record jsonb NOT NULL,
    receipt bytea,
    PRIMARY KEY(scope, operation, attempt),
    UNIQUE(scope, receipt)
);
CREATE INDEX IF NOT EXISTS parrot_provider_accounts
    ON parrot_provider_attempts(scope, account);
"#;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderAttemptKey {
    pub scope: String,
    pub tenant: String,
    pub application: String,
    pub run: String,
    pub request_id: String,
    pub request_digest: [u8; 32],
    pub streaming: bool,
    pub attempt: i64,
    pub provider: String,
    pub model: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProviderBillingState {
    /// Full reservation held. This includes successful externally billed
    /// gateway calls awaiting their independent receipt.
    Pending,
    /// The adapter guaranteed no dispatch. Only the original loop may retry.
    NotDispatched,
    /// The provider reported cumulative usage and ended normally.
    Reported,
    /// An independent authority confirmed the bill.
    Verified { receipt: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProviderAttempt {
    pub key: ProviderAttemptKey,
    pub state: ProviderBillingState,
    /// Raw cumulative provider report. The input reservation is a separate floor.
    pub usage: Usage,
    pub input_floor: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBill {
    pub key: ProviderAttemptKey,
    pub receipt: String,
    pub usage: Usage,
}

/// A trusted system must fence any former dispatcher and authenticate the
/// downstream bill before returning it. Never reissue inference to obtain it.
#[async_trait::async_trait]
pub trait ProviderBillingAuthority: Send + Sync {
    async fn lookup(&self, key: &ProviderAttemptKey) -> Result<Option<ProviderBill>>;

    /// Expiring authorities must return the authenticated UTC millisecond window.
    /// Existing authorities attest permanent ledger entries.
    async fn lookup_with_validity(
        &self,
        key: &ProviderAttemptKey,
    ) -> Result<Option<(ProviderBill, Option<std::ops::Range<u64>>)>> {
        Ok(self.lookup(key).await?.map(|bill| (bill, None)))
    }
}

pub(crate) struct Store {
    pool: PgPool,
    scope: String,
    budget: UsageBudget,
    hold: UsageTotals,
}

fn unavailable(_: sqlx::Error) -> ProviderError {
    ProviderError::Unavailable("provider accounting store".into())
}
fn invalid() -> ProviderError {
    ProviderError::InvalidRequest("invalid provider accounting binding".into())
}
fn conflict() -> ProviderError {
    ProviderError::Protocol("provider accounting conflict".into())
}
fn exhausted() -> ProviderError {
    ProviderError::BudgetExceeded("provider reservation".into())
}

fn digest(value: impl Serialize) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &value).map_err(|_| invalid())?;
    Ok(hash.finalize().into())
}

impl ProviderAttemptKey {
    /// Stable opaque identity shared by the dispatch and the read-only bill.
    pub fn lookup_id(&self) -> Result<String> {
        let bytes =
            serde_json::to_vec(&("parrot.provider-lookup.v1", self)).map_err(|_| invalid())?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    fn operation(&self) -> Result<[u8; 32]> {
        digest((&self.tenant, &self.application, &self.run, &self.request_id))
    }
    fn account(&self) -> Result<[u8; 32]> {
        digest((
            &self.tenant,
            &self.application,
            &self.run,
            &self.provider,
            &self.model,
        ))
    }
    fn unknown(&self) -> ProviderError {
        ProviderError::OutcomeUnknown {
            provider_id: self.provider.clone(),
            request_id: self.request_id.clone(),
        }
    }
}

impl ProviderAttempt {
    fn receipt_key(&self) -> Result<Option<Vec<u8>>> {
        let ProviderBillingState::Verified { receipt } = &self.state else {
            return Ok(None);
        };
        if label(receipt).is_err() || receipt.contains('\0') {
            return Err(conflict());
        }
        Ok(Some(
            digest((&self.key.tenant, &self.key.provider, receipt))?.to_vec(),
        ))
    }

    /// The admitted call and monotone usage so far, excluding unused headroom.
    pub fn charged(&self) -> Result<UsageTotals> {
        Ok(UsageTotals {
            calls: 1,
            bytes: self
                .input_floor
                .max(self.usage.input_bytes)
                .checked_add(self.usage.output_bytes)
                .ok_or_else(exhausted)?,
            input_tokens: self.usage.input_tokens,
            output_tokens: self.usage.output_tokens,
            cost_micros: self.usage.estimated_cost_micros,
        })
    }

    fn advance(&mut self, next: &Usage) -> Result<()> {
        let old = &self.usage;
        if next.input_tokens < old.input_tokens
            || next.output_tokens < old.output_tokens
            || next.input_bytes < old.input_bytes
            || next.output_bytes < old.output_bytes
            || next.estimated_cost_micros < old.estimated_cost_micros
        {
            return Err(conflict());
        }
        self.usage = next.clone();
        Ok(())
    }
}

fn subtract(total: UsageTotals, debit: UsageTotals) -> Result<UsageTotals> {
    Ok(UsageTotals {
        calls: total.calls.checked_sub(debit.calls).ok_or_else(conflict)?,
        input_tokens: total
            .input_tokens
            .checked_sub(debit.input_tokens)
            .ok_or_else(conflict)?,
        output_tokens: total
            .output_tokens
            .checked_sub(debit.output_tokens)
            .ok_or_else(conflict)?,
        bytes: total.bytes.checked_sub(debit.bytes).ok_or_else(conflict)?,
        cost_micros: total
            .cost_micros
            .checked_sub(debit.cost_micros)
            .ok_or_else(conflict)?,
    })
}

impl ProviderRouter {
    /// Open a shared budget, pinning the policy on first use. Each in-flight
    /// attempt holds its entire ceiling until a terminal record commits.
    /// Use for_run before dispatch. usage() remains a local diagnostic view.
    pub async fn postgres(
        registry: ProviderRegistry,
        policy: RoutePolicy,
        pool: PgPool,
        scope: &str,
        per_attempt: UsageTotals,
    ) -> Result<Self> {
        if per_attempt.calls != 1 || scope.contains('\0') {
            return Err(invalid());
        }
        UsageTotals::default()
            .accumulate(policy.budget, per_attempt)
            .map_err(|_| exhausted())?;
        let store = Store {
            scope: label(scope)?,
            pool,
            budget: policy.budget,
            hold: per_attempt,
        };
        sqlx::query(
            "INSERT INTO parrot_provider_budgets(scope,policy,allocated)
            VALUES ($1,$2,$3) ON CONFLICT (scope) DO NOTHING",
        )
        .bind(&store.scope)
        .bind(Json((store.budget, store.hold)))
        .bind(Json(UsageTotals::default()))
        .execute(&store.pool)
        .await
        .map_err(unavailable)?;
        let mut tx = store.begin().await?;
        store.lock(&mut tx).await?;
        tx.commit().await.map_err(unavailable)?;
        let mut router = Self::new(registry, policy);
        router.durable = Some(Arc::new(store));
        Ok(router)
    }

    fn binding(&self) -> Result<(&Store, &Run)> {
        Ok((
            self.durable.as_deref().ok_or_else(invalid)?,
            self.run.as_deref().ok_or_else(invalid)?,
        ))
    }

    /// Return the latest attempt. A completed duplicate never dispatches again.
    pub async fn provider_attempt(&self, request_id: &str) -> Result<Option<ProviderAttempt>> {
        let (store, run) = self.binding()?;
        let op = digest((&run.tenant, &run.application, &run.id, label(request_id)?))?;
        let mut tx = store.begin().await?;
        let result = store.latest(&mut tx, &op).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(result)
    }

    /// Aggregate actual cumulative usage across processes in one database snapshot.
    pub async fn durable_usage_for(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<Option<UsageTotals>> {
        let (store, run) = self.binding()?;
        let id = digest((
            &run.tenant,
            &run.application,
            &run.id,
            label(provider)?,
            label(model)?,
        ))?;
        let value: Option<Json<UsageTotals>> = sqlx::query_scalar(
            "SELECT jsonb_build_object('calls', count(*),
               'bytes', sum(greatest((record->>'input_floor')::numeric,(record#>>'{usage,input_bytes}')::numeric)
                         + (record#>>'{usage,output_bytes}')::numeric),
               'input_tokens', sum((record#>>'{usage,input_tokens}')::numeric),
               'output_tokens', sum((record#>>'{usage,output_tokens}')::numeric),
               'cost_micros', sum((record#>>'{usage,estimated_cost_micros}')::numeric))
             FROM parrot_provider_attempts WHERE scope=$1 AND account=$2 HAVING count(*)>0")
            .bind(&store.scope).bind(id.as_slice()).fetch_optional(&store.pool).await.map_err(unavailable)?;
        Ok(value.map(|v| v.0))
    }

    /// Reconcile a pending or reported attempt without calling a model. The
    /// authority runs outside the transaction. A changed snapshot rejects the bill.
    pub async fn reconcile_provider_bill(
        &self,
        request: &str,
        authority: &dyn ProviderBillingAuthority,
    ) -> Result<ProviderAttempt> {
        let prior = self.provider_attempt(request).await?.ok_or_else(invalid)?;
        match prior.state {
            ProviderBillingState::Verified { .. } => return Ok(prior),
            ProviderBillingState::NotDispatched => return Err(conflict()),
            _ => {}
        }
        let (bill, validity) = authority
            .lookup_with_validity(&prior.key)
            .await
            .map_err(|_| prior.key.unknown())?
            .ok_or_else(|| prior.key.unknown())?;
        if bill.key != prior.key {
            return Err(conflict());
        }
        let mut next = prior.clone();
        next.advance(&bill.usage)?;
        next.state = ProviderBillingState::Verified {
            receipt: bill.receipt,
        };
        self.binding()?.0.replace(&prior, &next, validity).await?;
        Ok(next)
    }
}

impl Store {
    async fn begin(&self) -> Result<Tx<'_>> {
        self.pool.begin().await.map_err(unavailable)
    }

    async fn lock(&self, tx: &mut Tx<'_>) -> Result<UsageTotals> {
        let (Json(policy), Json(allocated)) =
            sqlx::query_as::<_, (Json<(UsageBudget, UsageTotals)>, Json<UsageTotals>)>(
                "SELECT policy, allocated FROM parrot_provider_budgets WHERE scope=$1 FOR UPDATE",
            )
            .bind(&self.scope)
            .fetch_one(&mut **tx)
            .await
            .map_err(unavailable)?;
        if policy != (self.budget, self.hold) {
            return Err(conflict());
        }
        Ok(allocated)
    }

    async fn allocate(
        &self,
        tx: &mut Tx<'_>,
        mut total: UsageTotals,
        charge: UsageTotals,
    ) -> Result<()> {
        total
            .accumulate(self.budget, charge)
            .map_err(|_| exhausted())?;
        sqlx::query("UPDATE parrot_provider_budgets SET allocated=$2 WHERE scope=$1")
            .bind(&self.scope)
            .bind(Json(total))
            .execute(&mut **tx)
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn latest(&self, tx: &mut Tx<'_>, op: &[u8; 32]) -> Result<Option<ProviderAttempt>> {
        let row = sqlx::query_as::<_, (i64, Vec<u8>, Json<ProviderAttempt>, Option<Vec<u8>>)>(
            "SELECT attempt,account,record,receipt FROM parrot_provider_attempts
             WHERE scope=$1 AND operation=$2 ORDER BY attempt DESC LIMIT 1",
        )
        .bind(&self.scope)
        .bind(op.as_slice())
        .fetch_optional(&mut **tx)
        .await
        .map_err(unavailable)?;
        let Some((attempt, account, Json(record), receipt)) = row else {
            return Ok(None);
        };
        if record.key.scope != self.scope
            || record.key.operation()? != *op
            || record.key.attempt != attempt
            || record.key.account()?.as_slice() != account
            || record.receipt_key()? != receipt
        {
            return Err(conflict());
        }
        subtract(self.hold, record.charged()?)?;
        Ok(Some(record))
    }

    pub(crate) async fn reserve(
        &self,
        router: &ProviderRouter,
        account: Option<&Account>,
        request: &ModelRequest,
        streaming: bool,
        reservation: UsageTotals,
        previous: Option<ProviderAttemptKey>,
    ) -> Result<ProviderAttempt> {
        let account = account.ok_or_else(invalid)?;
        let run = &account.run;
        let mut key = ProviderAttemptKey {
            scope: self.scope.clone(),
            tenant: run.tenant.clone(),
            application: run.application.clone(),
            run: run.id.clone(),
            request_id: label(&request.request_id)?,
            request_digest: digest(request)?,
            provider: account.provider.clone(),
            model: account.model.clone(),
            streaming,
            attempt: 1,
        };
        let op = key.operation()?;
        let mut tx = self.begin().await?;
        let total = self.lock(&mut tx).await?;
        if let Some(prior) = self.latest(&mut tx, &op).await? {
            if prior.key.request_digest != key.request_digest || prior.key.streaming != streaming {
                return Err(conflict());
            }
            if prior.state != ProviderBillingState::NotDispatched
                || previous.as_ref() != Some(&prior.key)
            {
                return Err(prior.key.unknown());
            }
            key.attempt = prior.key.attempt.checked_add(1).ok_or_else(exhausted)?;
        } else if previous.is_some() {
            return Err(conflict());
        }
        subtract(self.hold, reservation).map_err(|_| exhausted())?;
        self.allocate(&mut tx, total, self.hold).await?;
        let record = ProviderAttempt {
            key: key.clone(),
            state: ProviderBillingState::Pending,
            input_floor: reservation.bytes,
            usage: Usage::default(),
        };
        sqlx::query(
            "INSERT INTO parrot_provider_attempts(scope,operation,attempt,account,record)
              VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(&self.scope)
        .bind(op.as_slice())
        .bind(key.attempt)
        .bind(key.account()?.as_slice())
        .bind(Json(&record))
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        // A rejected task-local reservation rolls this transaction back. On
        // lost commit acknowledgement the caller must inspect before acting.
        router.charge(Some(account), reservation)?;
        tx.commit().await.map_err(|_| key.unknown())?;
        Ok(record)
    }

    pub(crate) async fn record(&self, prior: &mut ProviderAttempt, usage: &Usage) -> Result<()> {
        let mut next = prior.clone();
        next.advance(usage)?;
        subtract(self.hold, next.charged()?).map_err(|_| exhausted())?;
        // Keep the reservation until finish. One CAS per usage frame also
        // rejects an old producer after a competing reconciliation.
        let updated = sqlx::query(
            "UPDATE parrot_provider_attempts SET record=$5
             WHERE scope=$1 AND operation=$2 AND attempt=$3 AND record=$4 AND receipt IS NULL",
        )
        .bind(&self.scope)
        .bind(prior.key.operation()?.as_slice())
        .bind(prior.key.attempt)
        .bind(Json(&*prior))
        .bind(Json(&next))
        .execute(&self.pool)
        .await
        .map_err(unavailable)?;
        if updated.rows_affected() != 1 {
            return Err(conflict());
        }
        *prior = next;
        Ok(())
    }

    /// The returned read transaction keeps verification from committing
    /// between checking the producer snapshot and enqueueing its frame.
    pub(crate) async fn lock_frame(&self, prior: &ProviderAttempt) -> Result<Tx<'_>> {
        let key = &prior.key;
        let mut tx = self.begin().await.map_err(|_| key.unknown())?;
        let current = sqlx::query(
            "SELECT 1 FROM parrot_provider_attempts
             WHERE scope=$1 AND operation=$2 AND attempt=$3 AND record=$4 AND receipt IS NULL
             FOR SHARE",
        )
        .bind(&self.scope)
        .bind(key.operation()?.as_slice())
        .bind(key.attempt)
        .bind(Json(prior))
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| key.unknown())?;
        if current.is_none() {
            return Err(key.unknown());
        }
        Ok(tx)
    }

    pub(crate) async fn finish(&self, prior: &ProviderAttempt, success: bool) -> Result<()> {
        let mut next = prior.clone();
        next.state = if success {
            ProviderBillingState::Reported
        } else {
            ProviderBillingState::NotDispatched
        };
        self.replace(prior, &next, None)
            .await
            .map_err(|_| prior.key.unknown())
    }

    async fn replace(
        &self,
        prior: &ProviderAttempt,
        next: &ProviderAttempt,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<()> {
        let key = &prior.key;
        let receipt = next.receipt_key()?;
        let charge = next.charged()?;
        subtract(self.hold, charge).map_err(|_| exhausted())?;
        let mut tx = self.begin().await?;
        let total = self.lock(&mut tx).await?;
        let before = if prior.state == ProviderBillingState::Pending {
            self.hold
        } else {
            prior.charged()?
        };
        self.allocate(&mut tx, subtract(total, before)?, charge)
            .await?;
        let updated = sqlx::query(
            "UPDATE parrot_provider_attempts SET record=$5, receipt=$6
            WHERE scope=$1 AND operation=$2 AND attempt=$3 AND record=$4 AND receipt IS NULL",
        )
        .bind(&self.scope)
        .bind(key.operation()?.as_slice())
        .bind(key.attempt)
        .bind(Json(prior))
        .bind(Json(next))
        .bind(receipt)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        if updated.rows_affected() != 1 {
            return Err(conflict());
        }
        if let Some(window) = validity {
            let now: i64 = sqlx::query_scalar(
                "select floor(extract(epoch from clock_timestamp())*1000)::bigint",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(unavailable)?;
            if !u64::try_from(now).is_ok_and(|ms| window.contains(&ms)) {
                return Err(key.unknown());
            }
        }
        tx.commit().await.map_err(|_| key.unknown())
    }
}
