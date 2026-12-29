//! Independent, read-only business and billing evidence for ordinary nodes.
use super::*;
use parrot_orchestration_core::{NodeContext, NodeSpec, OrchestrationValue, ResourceCost};
use parrot_orchestration_runtime::{ActiveNodeOutcome, ResolutionProof, ResolutionStop};
use ring::signature::{UnparsedPublicKey, ED25519};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
mod authority;
mod lookup;
pub(super) use lookup::Route;
pub use lookup::{OperationReceiptLookup, OperationReceiptQuery};
#[cfg(feature = "receipt-http-core")]
mod http;
pub(super) use authority::{check_expiry, intersect_validity};
#[cfg(all(feature = "receipt-http-core", feature = "workflow"))]
pub use http::HttpExternalReceiptLookup;
#[cfg(feature = "receipt-http-core")]
pub use http::HttpOperationReceiptLookup;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationReceiptKey {
    pub application: String,
    pub runtime: String,
    pub tenant: String,
    pub run: String,
    pub step: String,
    pub attempt: u32,
    pub operation: String,
    pub intent: [u8; 32],
}

impl OperationReceiptKey {
    /// Derive on admission. Send this identity to both authorities with the original request.
    pub fn new(node: &NodeSpec, ctx: &NodeContext, operation: &str) -> Result<Self, DurableError> {
        if node.id != ctx.node_id || ctx.attempt == 0 || !identifier(operation) {
            return Err(DurableError::Conflict);
        }
        let intent = Sha256::digest(
            serde_json::to_vec(&(
                "parrot.operation-request.v1",
                node,
                ctx.flow_version,
                &ctx.input,
                &ctx.state,
                &ctx.metadata,
                &ctx.budget,
            ))
            .map_err(json_error)?,
        )
        .into();
        Ok(Self {
            application: ctx.application_id.clone(),
            runtime: ctx.runtime_id.clone(),
            tenant: ctx.tenant_id.clone(),
            run: ctx.run_id.clone(),
            step: ctx.step_id.clone(),
            attempt: ctx.attempt,
            operation: operation.into(),
            intent,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum OperationFact {
    Completed(OrchestrationValue),
    Failed(String),
    Cancelled,
    Charge(ResourceCost),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OperationStatement {
    pub key: OperationReceiptKey,
    /// Stable downstream transaction identity shared by the two authorities.
    pub transaction: String,
    pub fact: OperationFact,
    pub issued_unix_ms: u64,
    pub expires_unix_ms: u64,
}

fn identifier(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
}

impl OperationStatement {
    pub fn signing_bytes(&self) -> Result<Vec<u8>, DurableError> {
        self.signing_bytes_at(0)
    }

    /// Version zero is reserved for existing locally pinned deployments.
    pub fn signing_bytes_at(&self, revision: u64) -> Result<Vec<u8>, DurableError> {
        if !identifier(&self.transaction)
            || self.expires_unix_ms <= self.issued_unix_ms
            || self.expires_unix_ms - self.issued_unix_ms > 300_000
        {
            return Err(DurableError::Conflict);
        }
        match &self.fact {
            OperationFact::Completed(v) => v
                .validate(Default::default())
                .map_err(|_| DurableError::Conflict)?,
            OperationFact::Failed(code) if !identifier(code) => return Err(DurableError::Conflict),
            _ => {}
        }
        if revision == 0 {
            serde_json::to_vec(&("parrot.operation-receipt.v1", self)).map_err(json_error)
        } else {
            serde_json::to_vec(&("parrot.operation-receipt.v2", revision, self)).map_err(json_error)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignedOperationFact {
    pub statement: OperationStatement,
    pub signature: Vec<u8>,
}

#[derive(Clone)]
pub struct PostgresOperationReceipts {
    db: PostgresAtomicDurableStore,
    keys: ExternalReceiptKeys,
    revision: u64,
}

impl PostgresOperationReceipts {
    /// Pin distinct authorities from trusted configuration for this tenant.
    pub fn new(
        db: PostgresAtomicDurableStore,
        keys: ExternalReceiptKeys,
    ) -> Result<Self, DurableError> {
        if keys.result == keys.charge || keys.result == [0; 32] || keys.charge == [0; 32] {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            db,
            keys,
            revision: 0,
        })
    }

    fn scope(&self, k: &OperationReceiptKey) -> Result<(), DurableError> {
        let ns = &self.db.namespace;
        if ns.application_id != k.application
            || ns.runtime_id != k.runtime
            || ns.tenant_id != k.tenant
        {
            return Err(DurableError::Conflict);
        }
        self.db.check_run(&k.run)
    }

    fn verify(
        &self,
        k: &OperationReceiptKey,
        proof: &SignedOperationFact,
        charge: bool,
    ) -> Result<(), DurableError> {
        let s = &proof.statement;
        if &s.key != k || charge != matches!(s.fact, OperationFact::Charge(_)) {
            return Err(DurableError::Conflict);
        }
        let public = if charge {
            self.keys.charge
        } else {
            self.keys.result
        };
        UnparsedPublicKey::new(&ED25519, public)
            .verify(&s.signing_bytes_at(self.revision)?, &proof.signature)
            .map_err(|_| DurableError::Conflict)
    }

    async fn active(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        s: &OperationStatement,
    ) -> Result<(), DurableError> {
        let k = &s.key;
        let raw:serde_json::Value=sqlx::query_scalar("select checkpoint from orchestration_runs
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
            and (checkpoint->'status' ? 'InFlight' or checkpoint->'status' ? 'Waiting' or checkpoint->'status' ? 'Unknown')")
            .bind(&k.application).bind(&k.runtime).bind(&k.tenant).bind(&k.run)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Fenced)?;
        let (cp, _) = history::header(raw)?;
        let a = cp.admission.ok_or(DurableError::Conflict)?;
        let active = cp
            .active_nodes
            .iter()
            .find(|n| n.context.step_id == k.step)
            .ok_or(DurableError::Fenced)?;
        let binding = a.operations.get(&k.step).ok_or(DurableError::Conflict)?;
        let reserved = binding.reserved_usage().ok_or(DurableError::Conflict)?;
        let ctx = &active.context;
        binding
            .verify(&active.node, ctx)
            .map_err(|_| DurableError::Conflict)?;
        if OperationReceiptKey::new(&active.node, ctx, &binding.operation_id)? != *k {
            return Err(DurableError::Conflict);
        }
        match &active.outcome {
            ActiveNodeOutcome::Unknown { operation_id, .. } if operation_id == &k.operation => {}
            ActiveNodeOutcome::InFlight => {
                let t = a.dispatch_queue.get(&k.step).ok_or(DurableError::Fenced)?;
                // The run lock serializes this decision with DispatchQueue::finish.
                // Only a dispatched attempt without a local receipt can reconcile.
                let sent: bool = sqlx::query_scalar(
                    "select exists(select from orchestration_node_attempts
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                    and step_id=$5 and attempt=$6 and claimed_by is not null and binding=$7
                    and result is null and result_digest is null)",
                )
                .bind(&k.application)
                .bind(&k.runtime)
                .bind(&k.tenant)
                .bind(&k.run)
                .bind(&k.step)
                .bind(i64::from(k.attempt))
                .bind(node_queue::binding(ctx, t)?)
                .fetch_one(&mut **tx)
                .await
                .map_err(sql_error)?;
                if !sent || t.settled || t.reserved != reserved {
                    return Err(DurableError::Fenced);
                }
            }
            _ => return Err(DurableError::Fenced),
        }
        if let OperationFact::Charge(cost) = &s.fact {
            if cost.bytes > reserved.bytes
                || cost.external_calls > reserved.external_calls
                || cost.cost_micros > reserved.cost_micros
            {
                return Err(DurableError::Conflict);
            }
        }
        Ok(())
    }

    /// Record one signed fact. Only the two authorities may renew an expired
    /// fact, and the transaction identity and business data must stay identical.
    pub async fn record(&self, incoming: &SignedOperationFact) -> Result<(), DurableError> {
        self.record_inner(incoming, None).await
    }

    async fn record_inner(
        &self,
        incoming: &SignedOperationFact,
        fence: Option<u64>,
    ) -> Result<(), DurableError> {
        let s = &incoming.statement;
        let k = &s.key;
        self.scope(k)?;
        let charge = matches!(s.fact, OperationFact::Charge(_));
        self.verify(k, incoming, charge)?;
        let mut tx = self.db.pool.begin().await.map_err(sql_error)?;
        self.db.lock_run(&mut tx, &k.run).await?;
        self.require_current(&mut tx).await?;
        let (mut pair, _) = Self::read(&mut tx, k).await?;
        for prior in pair.iter().flatten() {
            if prior.statement.key != *k || prior.statement.transaction != s.transaction {
                return Err(DurableError::Conflict);
            }
        }
        let target = &mut pair[usize::from(charge)];
        if let Some(previous) = target {
            if previous == incoming {
                return Ok(());
            }
            if previous.statement.fact != s.fact
                || (previous.statement.expires_unix_ms >= s.expires_unix_ms
                    && self.verify(k, previous, charge).is_ok())
            {
                return Err(DurableError::Conflict);
            }
        }
        self.active(&mut tx, s).await?;
        *target = Some(incoming.clone());
        let bytes = |i: usize| {
            pair[i]
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(json_error)
        };
        let n = sqlx::query(
            "insert into orchestration_operation_receipts
            (application_id,runtime_id,tenant_id,run_id,step_id,attempt,operation_id,result,charge)
            select $1,$2,$3,$4,$5,$6,$7,$8,$9
            where floor(extract(epoch from clock_timestamp())*1000)::bigint between $10 and $11
            on conflict(application_id,runtime_id,tenant_id,run_id,step_id,attempt)
            do update set result=excluded.result,charge=excluded.charge",
        )
        .bind(&k.application)
        .bind(&k.runtime)
        .bind(&k.tenant)
        .bind(&k.run)
        .bind(&k.step)
        .bind(i64::from(k.attempt))
        .bind(&k.operation)
        .bind(bytes(0)?)
        .bind(bytes(1)?)
        .bind(i64::try_from(s.issued_unix_ms).map_err(|_| DurableError::Conflict)?)
        .bind(i64::try_from(s.expires_unix_ms - 1).map_err(|_| DurableError::Conflict)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?
        .rows_affected();
        if n != 1 {
            return Err(DurableError::Conflict);
        }
        if let Some(token) = fence {
            self.db
                .verify_run_lease(&mut tx, &k.run, Some(sql_i64_u64(token, "lease")?))
                .await?;
        }
        // INSERT ... ON CONFLICT can wait on a row after evaluating its WHERE.
        let validity = intersect_validity(None, Some(s.issued_unix_ms..s.expires_unix_ms));
        check_expiry(&mut tx, validity).await?;
        self.db
            .finish_write(tx, "operation-receipt", &k.operation, u64::from(k.attempt))
            .await
    }

    async fn read(
        tx: &mut Transaction<'_, Postgres>,
        k: &OperationReceiptKey,
    ) -> Result<([Option<SignedOperationFact>; 2], u64), DurableError> {
        let row=sqlx::query("select operation_id,result,charge,floor(extract(epoch from clock_timestamp())*1000)::bigint as now_ms,
            exists(select from orchestration_node_attempts
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                and step_id=$5 and attempt=$6 and (claimed_by is null or result is not null)) as incompatible
            from orchestration_operation_receipts where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and run_id=$4 and step_id=$5 and attempt=$6")
            .bind(&k.application).bind(&k.runtime).bind(&k.tenant).bind(&k.run).bind(&k.step)
            .bind(i64::from(k.attempt)).fetch_optional(&mut **tx).await.map_err(sql_error)?;
        let Some(row) = row else {
            return Ok(([None, None], 0));
        };
        if row.try_get::<bool, _>("incompatible").map_err(sql_error)?
            || row
                .try_get::<String, _>("operation_id")
                .map_err(sql_error)?
                != k.operation
        {
            return Err(DurableError::Conflict);
        }
        let decode = |name: &str| {
            row.try_get::<Option<Vec<u8>>, _>(name)
                .map_err(sql_error)?
                .map(|bytes| serde_json::from_slice(&bytes))
                .transpose()
                .map_err(json_error)
        };
        Ok((
            [decode("result")?, decode("charge")?],
            db_u64(row.try_get("now_ms").map_err(sql_error)?, "clock")?,
        ))
    }

    /// Delegate NodeExecutor::resolution_proof here. Missing or expired facts
    /// never authorize a write, retry, or caller-supplied replacement output.
    pub async fn proof(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<ResolutionProof, DurableError> {
        let key = OperationReceiptKey::new(node, ctx, operation)?;
        self.scope(&key)?;
        let mut tx = self.db.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        self.require_current(&mut tx).await?;
        let (pair, now) = Self::read(&mut tx, &key).await?;
        let [Some(result), Some(charge)] = pair else {
            return Ok(ResolutionProof::Pending);
        };
        self.verify(&key, &result, false)?;
        self.verify(&key, &charge, true)?;
        tx.commit().await.map_err(sql_error)?;
        if result.statement.transaction != charge.statement.transaction {
            return Err(DurableError::Conflict);
        }
        if [&result, &charge]
            .iter()
            .any(|p| p.statement.issued_unix_ms > now || p.statement.expires_unix_ms <= now)
        {
            return Ok(ResolutionProof::Pending);
        }
        let OperationFact::Charge(usage) = charge.statement.fact else {
            return Err(DurableError::Conflict);
        };
        let cause = match result.statement.fact {
            OperationFact::Completed(output) => {
                return Ok(ResolutionProof::Metered {
                    output,
                    usage,
                    steps: 0,
                })
            }
            OperationFact::Failed(code) => ResolutionStop::Failed(code),
            OperationFact::Cancelled => ResolutionStop::Cancelled,
            OperationFact::Charge(_) => return Err(DurableError::Conflict),
        };
        Ok(ResolutionProof::Stopped {
            cause,
            metering: Some((usage, 0)),
        })
    }

    /// Read-only recovery for a claimed node that lost its local finish write.
    /// A stop is routed through Unknown so the runtime can process the proof
    /// with the same cancellation and failure policy as a live operation.
    pub async fn recover_attempt(
        &self,
        node: &NodeSpec,
        ctx: &NodeContext,
        operation: &str,
    ) -> Result<Option<parrot_orchestration_core::NodeOutcome>, DurableError> {
        use parrot_orchestration_core::NodeOutcome;
        match self.proof(node, ctx, operation).await? {
            ResolutionProof::Metered { output, .. } => Ok(Some(NodeOutcome::Completed {
                output,
                state_patch: None,
            })),
            ResolutionProof::Stopped { .. } => Ok(Some(NodeOutcome::Unknown {
                operation_id: operation.into(),
                reason: "reconcile signed stop".into(),
            })),
            _ => Ok(None),
        }
    }
}
