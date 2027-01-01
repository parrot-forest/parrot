use super::*;

#[derive(Serialize, Deserialize)]
pub(super) struct Account {
    budget: UsageBudget,
    pub(super) usage: UsageTotals,
}

pub(super) fn exhausted() -> StoreError {
    StoreError::Failure("turn tool budget exceeded".into())
}

// Lock order for all mutations: session, individual claim, turn account.
// Session ownership and cursor are checked by ledger_transaction.
impl PostgresAgentStore {
    pub(super) async fn read_tool_account(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        turn: &TurnBinding,
    ) -> Result<Option<Account>, StoreError> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "select account from parrot_agent_tool_budgets where application_id=$1 and runtime_id=$2
             and tenant_id=$3 and session_id=$4 and turn_id=$5 for update",
        )
        .bind(&self.application).bind(&self.runtime).bind(&self.tenant)
        .bind(&turn.session).bind(&turn.turn)
        .fetch_optional(&mut **tx).await.map_err(db_error)?;
        bytes
            .map(|raw| serde_json::from_slice(&raw).map_err(|_| invalid()))
            .transpose()
    }

    async fn save_tool_account(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        turn: &TurnBinding,
        account: &Account,
    ) -> Result<(), StoreError> {
        let rows = sqlx::query(
            "update parrot_agent_tool_budgets set account=$6 where application_id=$1 and runtime_id=$2
             and tenant_id=$3 and session_id=$4 and turn_id=$5",
        )
        .bind(&self.application).bind(&self.runtime).bind(&self.tenant)
        .bind(&turn.session).bind(&turn.turn).bind(encode(account)?)
        .execute(&mut **tx).await.map_err(db_error)?;
        if rows.rows_affected() != 1 {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) async fn charge_tool(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        turn: &TurnBinding,
        budget: UsageBudget,
        input: u64,
    ) -> Result<(), StoreError> {
        let initial = Account {
            budget,
            usage: UsageTotals::default(),
        };
        sqlx::query(
            "insert into parrot_agent_tool_budgets
             (application_id,runtime_id,tenant_id,session_id,turn_id,account)
             values ($1,$2,$3,$4,$5,$6) on conflict do nothing",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(&turn.session)
        .bind(&turn.turn)
        .bind(encode(&initial)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        let mut account = self
            .read_tool_account(tx, turn)
            .await?
            .ok_or_else(invalid)?;
        account.budget.max_calls = budget.max_calls.min(account.budget.max_calls);
        account.budget.max_bytes = budget.max_bytes.min(account.budget.max_bytes);
        account
            .usage
            .charge(account.budget, 0, 0, input, 0)
            .map_err(|_| exhausted())?;
        self.save_tool_account(tx, turn, &account).await
    }

    pub(super) async fn charge_output(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        key: &str,
        bytes: u64,
    ) -> Result<bool, StoreError> {
        let turn = self.turn.as_ref().ok_or_else(invalid)?;
        let mut account = self
            .read_tool_account(tx, turn)
            .await?
            .ok_or_else(invalid)?;
        // The effect has happened. Preserve the receipt, even if the result
        // cannot be delivered. Never authorize a second execution on retry.
        account.usage.bytes = account
            .usage
            .bytes
            .checked_add(bytes)
            .ok_or_else(exhausted)?;
        self.save_tool_account(tx, turn, &account).await?;
        let denied = account.usage.bytes > account.budget.max_bytes;
        if denied {
            sqlx::query(
                "update parrot_agent_claims set output_denied=true
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(key)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        }
        Ok(denied)
    }
}
