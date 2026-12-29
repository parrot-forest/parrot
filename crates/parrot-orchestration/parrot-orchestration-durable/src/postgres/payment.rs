//! Optional merchant-side payment journal. Deploy separately from the
//! orchestration database. The host owns the business transaction and must
//! authorize the order, merchant and workflow identity before using this API.
//! No payment is dispatched here.
//!
//! For a capture, update the merchant's own order only on first insertion.
//! The example assumes a merchant-owned orders table and a confirmed payment.
//! Sign the result only after [PaymentOrder::lookup] returns the committed row.
//!
//! ```no_run
//! use parrot_orchestration_durable::postgres::payment::{PaymentOrder, Posting};
//! use parrot_orchestration_runtime::DurableError;
//! use parrot_workflow_core::payment::PaymentAction;
//! use sqlx::PgPool;
//!
//! async fn record_capture(db: &PgPool, order: &PaymentOrder, transaction: &str)
//!     -> Result<(), DurableError>
//! {
//!     if order.intent.action != PaymentAction::Capture {
//!         return Err(DurableError::Conflict);
//!     }
//!     let store_error = |_| DurableError::Store("merchant database unavailable".into());
//!     let mut tx = db.begin().await.map_err(store_error)?;
//!     if order.post(&mut tx, transaction).await? == Posting::Inserted {
//!         let changed = sqlx::query(
//!             "update orders set captured = true where id = $1 and merchant = $2
//!              and currency = $3 and amount_minor = $4 and not captured"
//!         )
//!         .bind(&order.order_id).bind(&order.intent.merchant)
//!         .bind(&order.intent.currency).bind(order.intent.amount_minor)
//!         .execute(&mut *tx).await.map_err(store_error)?;
//!         if changed.rows_affected() != 1 {
//!             return Err(DurableError::Conflict);
//!         }
//!     }
//!     tx.commit().await.map_err(|_| DurableError::Unknown {
//!         operation_id: order.intent.operation.clone(),
//!         reason: "merchant commit not confirmed".into(),
//!     })
//! }
//! ```

use super::{json_error, sql_error, DurableError, ExternalSubflowKey};
use parrot_orchestration_core::OrchestrationValue;
use parrot_workflow_core::payment::{PaymentAction, PaymentIntent};
use sqlx::{Acquire, PgPool, Postgres, Transaction};

/// Apply once in the merchant database. Use a SELECT-only connection for
/// receipt recovery. One order has one capture and zero or more partial refunds.
pub const PAYMENT_SCHEMA: &str = r#"
create table if not exists parrot_payment_journal_v1 (
    service text collate "C" not null,
    merchant text collate "C" not null,
    operation text collate "C" not null,
    transaction_id text collate "C" not null,
    order_id text collate "C" not null,
    owner_scope text collate "C" not null,
    child_identity bytea not null unique,
    workflow_key text collate "C" not null,
    currency text collate "C" not null,
    amount_minor bigint not null check (amount_minor > 0),
    original_transaction text collate "C",
    refunded_minor bigint not null default 0 check (refunded_minor between 0 and amount_minor),
    primary key(service, merchant, operation),
    unique(service, merchant, transaction_id),
    check (original_transaction is null or
           (refunded_minor = 0 and original_transaction <> transaction_id))
);
create unique index if not exists parrot_payment_capture_v1
    on parrot_payment_journal_v1(service, merchant, order_id)
    where original_transaction is null;
"#;

/// Immutable binding supplied by the trusted business service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaymentOrder {
    pub order_id: String,
    pub key: ExternalSubflowKey,
    pub intent: PaymentIntent,
}

/// Both outcomes are provisional until the caller's transaction commits.
#[derive(Debug, PartialEq, Eq)]
#[must_use = "apply the business mutation only for a newly inserted posting"]
pub enum Posting {
    Inserted,
    Replayed,
}

impl PaymentOrder {
    fn validate(&self) -> Result<(), DurableError> {
        self.intent.validate().map_err(|_| DurableError::Conflict)?;
        let ns = &self.key.namespace;
        if self.order_id.len() > 256
            || [
                &self.order_id,
                &ns.application_id,
                &ns.runtime_id,
                &ns.tenant_id,
                &ns.run_id,
                &self.key.child_run_id,
                &self.key.parent_step_id,
            ]
            .iter()
            .any(|s| s.trim().is_empty() || s.contains('\0'))
        {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    fn original(&self) -> Option<&str> {
        match &self.intent.action {
            PaymentAction::Capture => None,
            PaymentAction::Refund {
                original_transaction,
            } => Some(original_transaction),
        }
    }

    /// Commit a posting and its business mutation in one merchant transaction.
    /// Use only the supplied connection for the mutation. Never dispatch a
    /// payment or start another transaction in the callback. An exact replay
    /// skips the callback. Resolve a missing commit acknowledgement with
    /// [Self::lookup] on the authoritative primary, never by redispatching.
    pub async fn apply<F>(
        &self,
        db: &PgPool,
        transaction: &str,
        mutate: F,
    ) -> Result<Posting, DurableError>
    where
        F: for<'a> FnOnce(
            &'a mut sqlx::PgConnection,
        ) -> futures::future::BoxFuture<'a, Result<(), DurableError>>,
    {
        let mut tx = db.begin().await.map_err(sql_error)?;
        let posting = self.post(&mut tx, transaction).await?;
        if posting == Posting::Inserted {
            mutate(&mut tx).await?;
        } else {
            tx.rollback().await.map_err(sql_error)?;
            return Ok(posting);
        }
        tx.commit().await.map_err(|_| DurableError::Unknown {
            operation_id: self.intent.operation.clone(),
            reason: "merchant commit not confirmed".into(),
        })?;
        Ok(posting)
    }

    /// Stage a confirmed transaction in the same PostgreSQL transaction as
    /// the host's order mutation. A duplicate must not repeat the mutation.
    /// On error roll back the outer transaction. After an ambiguous commit,
    /// use [Self::lookup] against the authoritative primary before settling.
    pub async fn post(
        &self,
        business: &mut Transaction<'_, Postgres>,
        transaction: &str,
    ) -> Result<Posting, DurableError> {
        self.validate()?;
        self.intent
            .receipt(transaction)
            .map_err(|_| DurableError::Conflict)?;
        let ns = &self.key.namespace;
        let scope = serde_json::to_string(&(&ns.application_id, &ns.runtime_id, &ns.tenant_id))
            .map_err(json_error)?;
        let child = serde_json::to_vec(&(ns, &self.key.child_run_id)).map_err(json_error)?;
        let identity = ring::digest::digest(&ring::digest::SHA256, &child);
        let intent = &self.intent;
        // A rejected refund must not leave a posting behind even if the
        // caller catches the conflict and commits unrelated work.
        let mut tx = business.begin().await.map_err(sql_error)?;
        let inserted = sqlx::query(
            "insert into parrot_payment_journal_v1
             (service,merchant,operation,transaction_id,order_id,owner_scope,child_identity,
              workflow_key,currency,amount_minor,original_transaction)
             values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) on conflict do nothing",
        )
        .bind(&intent.service)
        .bind(&intent.merchant)
        .bind(&intent.operation)
        .bind(transaction)
        .bind(&self.order_id)
        .bind(&scope)
        .bind(identity.as_ref())
        .bind(serde_json::to_string(&self.key).map_err(json_error)?)
        .bind(&intent.currency)
        .bind(intent.amount_minor)
        .bind(self.original())
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?
        .rows_affected();
        if inserted == 0 {
            let stored = self.read(&mut *tx).await?;
            tx.rollback().await.map_err(sql_error)?;
            return if stored.as_deref() == Some(transaction) {
                Ok(Posting::Replayed)
            } else {
                Err(DurableError::Conflict)
            };
        }
        if let Some(original) = self.original() {
            // The capture row serializes refund writers. Subtract first so
            // even a maximum-sized amount cannot overflow the predicate.
            let updated = sqlx::query(
                "update parrot_payment_journal_v1 set refunded_minor=refunded_minor+$1
                 where service=$2 and merchant=$3 and transaction_id=$4 and order_id=$5
                 and owner_scope=$6 and currency=$7 and original_transaction is null
                 and amount_minor-refunded_minor >= $1",
            )
            .bind(intent.amount_minor)
            .bind(&intent.service)
            .bind(&intent.merchant)
            .bind(original)
            .bind(&self.order_id)
            .bind(&scope)
            .bind(&intent.currency)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?
            .rows_affected();
            if updated != 1 {
                tx.rollback().await.map_err(sql_error)?;
                return Err(DurableError::Conflict);
            }
        }
        tx.commit().await.map_err(sql_error)?;
        Ok(Posting::Inserted)
    }

    async fn read<'a>(
        &self,
        db: impl sqlx::Executor<'a, Database = Postgres>,
    ) -> Result<Option<String>, DurableError> {
        let i = &self.intent;
        sqlx::query_scalar(
            "select transaction_id from parrot_payment_journal_v1
             where service=$1 and merchant=$2 and operation=$3 and order_id=$4
             and workflow_key=$5 and currency=$6 and amount_minor=$7
             and original_transaction is not distinct from $8",
        )
        .bind(&i.service)
        .bind(&i.merchant)
        .bind(&i.operation)
        .bind(&self.order_id)
        .bind(serde_json::to_string(&self.key).map_err(json_error)?)
        .bind(&i.currency)
        .bind(i.amount_minor)
        .bind(self.original())
        .fetch_optional(db)
        .await
        .map_err(sql_error)
    }

    /// Read the original receipt from a separate connection. Only the
    /// authorized result signer may attest this value for the bound child.
    /// Absence is inconclusive and never authorizes a new dispatch.
    pub async fn lookup(&self, db: &PgPool) -> Result<Option<OrchestrationValue>, DurableError> {
        self.validate()?;
        self.read(db)
            .await?
            .map(|transaction| {
                self.intent
                    .receipt(&transaction)
                    .map_err(|_| DurableError::Conflict)
            })
            .transpose()
    }
}
