use super::*;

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
        valid_id(key)?;
        valid_id(fingerprint)?;
        let row: Option<(String, Option<Vec<u8>>)> = sqlx::query_as(
            "select fingerprint,result from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        match row {
            Some((saved, bytes)) => inspect_bound(&saved, fingerprint, decode(bytes)?),
            None => Ok(None),
        }
    }

    async fn claim(&self, key: &str, fingerprint: &str) -> Result<IdempotencyClaim, StoreError> {
        valid_id(key)?;
        valid_id(fingerprint)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let changed = sqlx::query(
            "insert into parrot_agent_claims
             (application_id,runtime_id,tenant_id,operation_id,fingerprint)
             values ($1,$2,$3,$4,$5) on conflict do nothing",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .bind(fingerprint)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if changed.rows_affected() == 1 {
            finish(tx, key).await?;
            return Ok(IdempotencyClaim::New);
        }
        let saved: String = sqlx::query_scalar(
            "select fingerprint from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        inspect_bound(&saved, fingerprint, None)?;
        Ok(IdempotencyClaim::Existing)
    }

    async fn complete(&self, key: &str, result: AgentValue) -> Result<(), StoreError> {
        valid_id(key)?;
        result.validate(Default::default()).map_err(|_| invalid())?;
        let bytes = encode(&result)?;
        if decode(Some(bytes.clone()))?.as_ref() != Some(&result) {
            return Err(invalid());
        }
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let changed = sqlx::query(
            "update parrot_agent_claims set result=$5
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4
             and result is null",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .bind(&bytes)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if changed.rows_affected() == 1 {
            return finish(tx, key).await;
        }
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "select result from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .flatten();
        if saved.as_ref() != Some(&bytes) {
            return Err(StoreError::Failure(
                "missing or conflicting tool receipt".into(),
            ));
        }
        Ok(())
    }

    async fn result(&self, key: &str) -> Result<Option<AgentValue>, StoreError> {
        valid_id(key)?;
        let bytes = sqlx::query_scalar(
            "select result from parrot_agent_claims
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and operation_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .flatten();
        decode(bytes)
    }
}
