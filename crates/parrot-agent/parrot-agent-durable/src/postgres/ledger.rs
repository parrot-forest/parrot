use super::*;
use crate::session::{valid, SessionCursor};
use sha2::{Digest, Sha256};
mod budget;

#[derive(Clone)]
pub(super) struct TurnBinding {
    session: String,
    turn: String,
    writer: String,
    expected: SessionCursor,
}

impl PostgresAgentStore {
    /// Bind a ToolLoopExecutor ledger to a trusted owner and an open turn.
    /// Keep the same run ID and principal scope across handoff. Already
    /// admitted operations may have run and must be reconciled by the new owner.
    /// ToolRunner pins the first tool call and byte limits for this turn. Later
    /// admissions may tighten them. Drain legacy turns before upgrading writers:
    /// old claims have no byte counts and cannot reconstruct past usage.
    pub fn turn_ledger(
        &self,
        session: &str,
        turn: &str,
        writer: &str,
        expected: SessionCursor,
    ) -> Result<Arc<dyn IdempotencyStore>, StoreError> {
        for part in [session, turn, writer] {
            valid(part)?;
        }
        let mut bound = self.clone();
        bound.turn = Some(TurnBinding {
            session: session.into(),
            turn: turn.into(),
            writer: writer.into(),
            expected,
        });
        Ok(Arc::new(bound))
    }

    async fn ledger_transaction(
        &self,
        key: &str,
    ) -> Result<(Transaction<'_, Postgres>, String), StoreError> {
        valid_id(key)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let Some(binding) = &self.turn else {
            return Ok((tx, key.into()));
        };
        // Conflicts with session changes until the claim or settlement commits.
        let row = sqlx::query_as(
            "select revision,generation,document from parrot_agent_sessions
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and session_id=$4 for share",
        )
        .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(&binding.session)
        .fetch_optional(&mut *tx).await.map_err(db_error)?.ok_or_else(invalid)?;
        let state = sessions::read(&binding.session, row)?;
        if state.cursor != binding.expected
            || state.owner != binding.writer
            || state.pending.is_some()
            || !state
                .session
                .turns
                .last()
                .is_some_and(|turn| !turn.completed && turn.id == binding.turn)
        {
            return Err(StoreError::Failure(
                "inactive session turn or stale owner".into(),
            ));
        }
        // Owner and generation deliberately do not change the receipt namespace.
        let bytes =
            serde_json::to_vec(&(&binding.session, &binding.turn, key)).map_err(|_| invalid())?;
        Ok((tx, format!("turn:v1:{:x}", Sha256::digest(bytes))))
    }
}

fn decode(bytes: Option<Vec<u8>>) -> Result<Option<AgentValue>, StoreError> {
    bytes
        .map(|raw| serde_json::from_slice(&raw).map_err(|_| invalid()))
        .transpose()
}

#[async_trait]
impl IdempotencyStore for PostgresAgentStore {
    async fn inspect_claim(
        &self,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<ClaimState>, StoreError> {
        valid_id(fingerprint)?;
        let (mut tx, key) = self.ledger_transaction(key).await?;
        let row: Option<(String, Option<Vec<u8>>, bool)> = sqlx::query_as(
            "select fingerprint,result,output_denied from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        match row {
            Some((_, _, true)) => Err(budget::exhausted()),
            Some((saved, bytes, false)) => inspect_bound(&saved, fingerprint, decode(bytes)?),
            None => Ok(None),
        }
    }

    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError> {
        if self.turn.is_some() && key.starts_with("tool:") {
            return Err(StoreError::Failure("metered tool claim required".into()));
        }
        self.claim_inner(key, fingerprint, None).await
    }

    fn requires_tool_claim(&self) -> bool {
        self.turn.is_some()
    }

    async fn tool_usage(&self) -> Result<Option<UsageTotals>, StoreError> {
        let Some(turn) = &self.turn else {
            return Ok(None);
        };
        let (mut tx, _) = self.ledger_transaction("tool-usage").await?;
        Ok(Some(
            self.read_tool_account(&mut tx, turn)
                .await?
                .map_or_else(UsageTotals::default, |a| a.usage),
        ))
    }

    async fn claim_tool(
        &self,
        key: &str,
        fingerprint: &str,
        budget: UsageBudget,
        input_bytes: u64,
    ) -> Result<IdempotencyClaim, StoreError> {
        let metering = self.turn.as_ref().map(|turn| (turn, budget, input_bytes));
        self.claim_inner(key, fingerprint, metering).await
    }

    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        self.complete_inner(key, result).await
    }

    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError> {
        let (mut tx, key) = self.ledger_transaction(key).await?;
        decode(self.receipt_bytes(&mut tx, &key).await?)
    }
}

impl PostgresAgentStore {
    async fn claim_inner(
        &self,
        key: &str,
        fingerprint: &str,
        metering: Option<(&TurnBinding, UsageBudget, u64)>,
    ) -> Result<IdempotencyClaim, StoreError> {
        valid_id(fingerprint)?;
        let (mut tx, key) = self.ledger_transaction(key).await?;
        let changed = sqlx::query(
            "insert into parrot_agent_claims
             (application_id,runtime_id,tenant_id,operation_id,fingerprint,metered_tool)
             values ($1,$2,$3,$4,$5,$6) on conflict do nothing",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(&key)
        .bind(fingerprint)
        .bind(metering.is_some())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if changed.rows_affected() == 1 {
            if let Some((turn, budget, input)) = metering {
                self.charge_tool(&mut tx, turn, budget, input).await?;
            }
            finish(tx, &key).await?;
            return Ok(IdempotencyClaim::New);
        }
        let (saved, metered): (String, bool) = sqlx::query_as(
            "select fingerprint,metered_tool from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if metered != metering.is_some() {
            return Err(invalid());
        }
        inspect_bound(&saved, fingerprint, None)?;
        Ok(IdempotencyClaim::Existing)
    }

    async fn complete_inner(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        valid_id(key)?;
        result.validate(Default::default()).map_err(|_| invalid())?;
        let bytes = encode(&result)?;
        if decode(Some(bytes.clone()))?.as_ref() != Some(&result) {
            return Err(invalid());
        }
        let (mut tx, key) = self.ledger_transaction(key).await?;
        let changed: Option<bool> = sqlx::query_scalar(
            "update parrot_agent_claims set result=$5
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4
             and result is null returning metered_tool",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(&key)
        .bind(&bytes)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some(metered) = changed {
            if metered
                && self
                    .charge_output(&mut tx, &key, bytes.len() as u64)
                    .await?
            {
                finish(tx, &key).await?;
                return Err(budget::exhausted());
            }
            return finish(tx, &key).await;
        }
        let saved = self.receipt_bytes(&mut tx, &key).await?;
        if saved.as_ref() != Some(&bytes) {
            return Err(StoreError::Failure(
                "missing or conflicting tool receipt".into(),
            ));
        }
        Ok(())
    }

    async fn receipt_bytes(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        key: &str,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let row: Option<(Option<Vec<u8>>, bool)> = sqlx::query_as(
            "select result,output_denied from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?;
        match row {
            Some((_, true)) => Err(budget::exhausted()),
            Some((bytes, false)) => Ok(bytes),
            None => Ok(None),
        }
    }
}
