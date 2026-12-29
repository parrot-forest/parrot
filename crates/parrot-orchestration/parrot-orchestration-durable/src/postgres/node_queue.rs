//! Fenced handoff of local node attempts, independent of sibling revisions.
use super::*;
use parrot_orchestration_core::NodeContext;
use parrot_orchestration_runtime::{
    CheckpointStatus, DispatchQueue, DispatchReceipt, DispatchState, DispatchTicket,
};
use sha2::{Digest, Sha256};

pub(super) fn binding(ctx: &NodeContext, ticket: &DispatchTicket) -> Result<Vec<u8>, DurableError> {
    if ticket.attempt != ctx.attempt {
        return Err(DurableError::Conflict);
    }
    // Settlement belongs to the parent checkpoint, not to the immutable request.
    let original = DispatchTicket {
        settled: false,
        ..ticket.clone()
    };
    Ok(
        Sha256::digest(serde_json::to_vec(&("node-ticket-v1", ctx, original)).map_err(json_error)?)
            .to_vec(),
    )
}

impl PostgresAtomicDurableStore {
    pub(super) async fn stage_nodes(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        if !matches!(cp.status, CheckpointStatus::InFlight { .. }) {
            sqlx::query("delete from orchestration_node_attempts where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
                .execute(&mut **tx).await.map_err(sql_error)?;
            return Ok(());
        }
        let a = cp.admission.as_ref().ok_or(DurableError::Conflict)?;
        for (step, t) in &a.dispatch_queue {
            if a.dispatch_revisions.get(step) != Some(&cp.checkpoint_version) {
                continue;
            }
            let active = cp
                .active_nodes
                .get(t.position as usize)
                .ok_or(DurableError::Conflict)?;
            let ctx = &active.context;
            if &ctx.step_id != step
                || ctx.run_id != ns.run_id
                || ctx.tenant_id != ns.tenant_id
                || ctx.application_id != ns.application_id
                || ctx.runtime_id != ns.runtime_id
            {
                return Err(DurableError::Conflict);
            }
            sqlx::query(
                "insert into orchestration_node_attempts
                (application_id,runtime_id,tenant_id,run_id,step_id,attempt,binding,expires)
                values ($1,$2,$3,$4,$5,$6,$7,$8)",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&ns.run_id)
            .bind(step)
            .bind(i64::from(ctx.attempt))
            .bind(binding(ctx, t)?)
            .bind(i64::try_from(t.expires_unix_ms).map_err(|_| DurableError::Conflict)?)
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
        }
        Ok(())
    }

    async fn node_tx(
        &self,
        ctx: &NodeContext,
        revision: u64,
        fence: u64,
    ) -> Result<Transaction<'_, Postgres>, DurableError> {
        let ns = &self.namespace;
        if !self.local_dispatch
            || ctx.run_id != ns.run_id
            || ctx.tenant_id != ns.tenant_id
            || ctx.runtime_id != ns.runtime_id
            || ctx.application_id != ns.application_id
        {
            return Err(DurableError::Fenced);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, &ctx.run_id).await?;
        let valid:bool=sqlx::query_scalar("select exists(select from orchestration_runs where application_id=$1 and runtime_id=$2
            and tenant_id=$3 and run_id=$4 and checkpoint_version=$5 and checkpoint->'status' ? 'InFlight')")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(i64::try_from(revision).map_err(|_|DurableError::Conflict)?)
            .fetch_one(&mut *tx).await.map_err(sql_error)?;
        if !valid {
            return Err(DurableError::Fenced);
        }
        self.verify_run_lease(
            &mut tx,
            &ctx.run_id,
            Some(i64::try_from(fence).map_err(|_| DurableError::Fenced)?),
        )
        .await?;
        Ok(tx)
    }
}

#[async_trait]
impl DispatchQueue for PostgresAtomicDurableStore {
    async fn state(
        &self,
        ctx: &NodeContext,
        t: &DispatchTicket,
    ) -> Result<DispatchState, DurableError> {
        let ns = &self.namespace;
        let key = binding(ctx, t)?;
        let row=sqlx::query("select claimed_by,result,result_digest,
           exists(select from orchestration_operation_receipts
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and step_id=$5 and attempt=$6) as external
           from orchestration_node_attempts
           where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and step_id=$5 and attempt=$6 and binding=$7 and expires=$8")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(&ctx.step_id).bind(i64::from(ctx.attempt)).bind(&key).bind(t.expires_unix_ms as i64)
            .fetch_optional(&self.pool).await.map_err(sql_error)?.ok_or(DurableError::Fenced)?;
        let claimed: Option<i64> = row.try_get("claimed_by").map_err(sql_error)?;
        let result: Option<Vec<u8>> = row.try_get("result").map_err(sql_error)?;
        // An earlier writer could leave two sources of settlement. Never
        // prefer either source or redispatch an externally observed attempt.
        if row.try_get::<bool, _>("external").map_err(sql_error)?
            && (claimed.is_none() || result.is_some())
        {
            return Err(DurableError::Conflict);
        }
        match (claimed, result) {
            (Some(_), Some(bytes)) => {
                let digest: Vec<u8> = row.try_get("result_digest").map_err(sql_error)?;
                if Sha256::new()
                    .chain_update(&key)
                    .chain_update(&bytes)
                    .finalize()
                    .as_slice()
                    != digest
                {
                    return Err(DurableError::Conflict);
                }
                Ok(DispatchState::Finished(Box::new(
                    serde_json::from_slice(&bytes).map_err(json_error)?,
                )))
            }
            (Some(_), None) => Ok(DispatchState::Dispatched),
            (None, None) => Ok(DispatchState::Queued),
            _ => Err(DurableError::Conflict),
        }
    }
    async fn claim(
        &self,
        ctx: &NodeContext,
        t: &DispatchTicket,
        revision: u64,
        fence: u64,
    ) -> Result<bool, DurableError> {
        let mut tx = self.node_tx(ctx, revision, fence).await?;
        let valid: Option<bool> = sqlx::query_scalar(
            "update orchestration_node_attempts set claimed_by=$8
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and step_id=$5
              and attempt=$6 and binding=$7 and claimed_by is null and expires=$9
              and not exists(select from orchestration_operation_receipts
                  where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                  and step_id=$5 and attempt=$6)
            returning expires>floor(extract(epoch from clock_timestamp())*1000)::bigint",
        )
        .bind(&ctx.application_id)
        .bind(&ctx.runtime_id)
        .bind(&ctx.tenant_id)
        .bind(&ctx.run_id)
        .bind(&ctx.step_id)
        .bind(i64::from(ctx.attempt))
        .bind(binding(ctx, t)?)
        .bind(fence as i64)
        .bind(t.expires_unix_ms as i64)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if !valid.ok_or(DurableError::Fenced)? {
            return Ok(false);
        }
        self.verify_run_lease(&mut tx, &ctx.run_id, Some(fence as i64))
            .await?;
        self.finish_write(tx, "node-claim", &ctx.step_id, revision)
            .await?;
        Ok(true)
    }
    async fn finish(
        &self,
        ctx: &NodeContext,
        t: &DispatchTicket,
        revision: u64,
        fence: u64,
        receipt: &DispatchReceipt,
    ) -> Result<(), DurableError> {
        let mut tx = self.node_tx(ctx, revision, fence).await?;
        let bytes = serde_json::to_vec(receipt).map_err(json_error)?;
        let key = binding(ctx, t)?;
        let digest = Sha256::new()
            .chain_update(&key)
            .chain_update(&bytes)
            .finalize()
            .to_vec();
        // Under the same run lock as record_inner, even a partial external
        // receipt reserves settlement for reconciliation by operation ID.
        let updated = sqlx::query(
            "update orchestration_node_attempts set result=$9,result_digest=$10
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and step_id=$5
              and attempt=$6 and binding=$7 and claimed_by=$8 and result is null
              and not exists(select from orchestration_operation_receipts
                  where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                  and step_id=$5 and attempt=$6)",
        )
        .bind(&ctx.application_id)
        .bind(&ctx.runtime_id)
        .bind(&ctx.tenant_id)
        .bind(&ctx.run_id)
        .bind(&ctx.step_id)
        .bind(i64::from(ctx.attempt))
        .bind(key)
        .bind(fence as i64)
        .bind(bytes)
        .bind(digest)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if updated.rows_affected() != 1 {
            return Err(DurableError::Fenced);
        }
        self.verify_run_lease(&mut tx, &ctx.run_id, Some(fence as i64))
            .await?;
        self.finish_write(tx, "node-finish", &ctx.step_id, revision)
            .await
    }
}
