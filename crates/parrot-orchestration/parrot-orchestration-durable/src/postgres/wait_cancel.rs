//! Fenced cancellation of passive waits under the run advisory lock.
use super::*;
use crate::EventConsumer;
use parrot_orchestration_core::{EventKind, OrchestrationValue};
use parrot_orchestration_runtime::{ActiveNode, ActiveNodeOutcome};
use parrot_workflow_core::{TIMER, WAIT_EVENT};
use sha2::{Digest, Sha256};

fn identity(active: &ActiveNode, command: &str, passive: bool) -> Result<String, DurableError> {
    let ActiveNodeOutcome::Waiting { wait } = &active.outcome else {
        return Err(DurableError::Conflict);
    };
    let node = &active.node;
    let ctx = &active.context;
    if ctx.step_id.trim().is_empty() || ctx.node_id != node.id || command.trim().is_empty() {
        return Err(DurableError::Conflict);
    }
    match node.kind.as_str() {
        TIMER if wait.key == format!("{}:timer:{}", ctx.run_id, node.id) => {}
        _ if passive && !wait.key.trim().is_empty() => {}
        WAIT_EVENT => {
            let prefix = format!("{}:", node.id);
            let route = wait
                .key
                .strip_prefix(&prefix)
                .ok_or(DurableError::Conflict)?;
            if !route.contains(':') {
                return Err(DurableError::Conflict);
            }
            if let OrchestrationValue::Map(config) = &node.config {
                if let (Some(OrchestrationValue::Text(kind)), Some(OrchestrationValue::Text(key))) =
                    (config.get("event_type"), config.get("correlation_key"))
                {
                    if route != format!("{kind}:{key}") {
                        return Err(DurableError::Conflict);
                    }
                }
            }
        }
        _ => return Err(DurableError::Conflict),
    }
    let evidence = serde_json::to_vec(&(
        command,
        &ctx.tenant_id,
        EventConsumer::from(ctx),
        &node.kind,
        &node.version,
        &wait.key,
    ))
    .map_err(json_error)?;
    Ok(format!("wait-cancel:v1:{:x}", Sha256::digest(evidence)))
}

impl PostgresAtomicDurableStore {
    pub(super) async fn cancel_passive_wait(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        active: &ActiveNode,
        command: &str,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let ctx = &active.context;
        let passive = self.passive(active);
        let op = identity(active, command, passive)?;
        if passive {
            let ActiveNodeOutcome::Waiting { wait } = &active.outcome else {
                return Err(DurableError::Conflict);
            };
            self.stage_wake(tx, active, &wait.key, true).await?;
            let written = sqlx::query(
                "insert into orchestration_application_cancellations as saved
                 (application_id,runtime_id,tenant_id,run_id,step_id,attempt,command_id,proof)
                 values ($1,$2,$3,$4,$5,$6,$7,$8)
                 on conflict (application_id,runtime_id,tenant_id,run_id,step_id)
                 do update set proof=excluded.proof where saved.proof=excluded.proof
                   and saved.attempt=excluded.attempt and saved.command_id=excluded.command_id",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&ctx.run_id)
            .bind(&ctx.step_id)
            .bind(i64::from(ctx.attempt))
            .bind(command)
            .bind(&op)
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
            return if written.rows_affected() == 1 {
                Ok(())
            } else {
                Err(DurableError::Conflict)
            };
        }
        let inserted = sqlx::query(
            "insert into orchestration_workflow_receipts
            (application_id,runtime_id,tenant_id,run_id,kind,object_id,operation_id,body,resumable)
            values($1,$2,$3,$4,'wait_cancel',$5,$6,$7,true)
            on conflict(application_id,runtime_id,tenant_id,run_id,kind,object_id) do nothing",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&ctx.run_id)
        .bind(&ctx.step_id)
        .bind(&op)
        .bind(command.as_bytes())
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?
        .rows_affected();
        if inserted == 0 {
            let same:bool=sqlx::query_scalar("select operation_id=$6 and body=$7 and resumable from orchestration_workflow_receipts
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and kind='wait_cancel' and object_id=$5")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ctx.run_id)
                .bind(&ctx.step_id).bind(&op).bind(command.as_bytes()).fetch_one(&mut **tx).await.map_err(sql_error)?;
            return if same {
                Ok(())
            } else {
                Err(DurableError::Conflict)
            };
        }
        if active.node.kind == TIMER {
            let count=sqlx::query("delete from orchestration_timers where application_id=$1 and runtime_id=$2 and tenant_id=$3
                and run_id=$4 and timer_id=$5")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ctx.run_id)
                .bind(format!("{}:timer:{}",ctx.run_id,ctx.node_id)).execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
            if count != 1 {
                return Err(DurableError::Conflict);
            }
        } else if active.node.kind == WAIT_EVENT {
            sqlx::query("update orchestration_inbox set receipt=null,expires=0,consumer=null
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and consumer=$4 and not consumed")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id)
                .bind(serde_json::to_value(EventConsumer::from(ctx)).map_err(json_error)?)
                .execute(&mut **tx).await.map_err(sql_error)?;
        }
        Ok(())
    }

    pub(super) async fn cancelled_attempt(
        &self,
        active: &ActiveNode,
    ) -> Result<bool, DurableError> {
        if (!matches!(active.node.kind.as_str(), TIMER | WAIT_EVENT) && !self.passive(active))
            || !matches!(active.outcome, ActiveNodeOutcome::Waiting { .. })
        {
            return Ok(false);
        }
        let ctx = &active.context;
        let ns = &self.namespace;
        self.check_run(&ctx.run_id)?;
        if ctx.application_id != ns.application_id
            || ctx.runtime_id != ns.runtime_id
            || ctx.tenant_id != ns.tenant_id
        {
            return Err(DurableError::Conflict);
        }
        let row=sqlx::query(
            "select c.command_id,a.attempt,a.command_id as app_command,a.proof,
                    e.operation_id,e.body,e.resumable from orchestration_run_commands c
            left join orchestration_application_cancellations a
              on c.application_id=a.application_id and c.runtime_id=a.runtime_id
              and c.tenant_id=a.tenant_id and c.run_id=a.run_id and a.step_id=$5
            left join orchestration_workflow_receipts e on c.application_id=e.application_id and c.runtime_id=e.runtime_id
              and c.tenant_id=e.tenant_id and c.run_id=e.run_id and e.kind='wait_cancel' and e.object_id=$5
            where c.application_id=$1 and c.runtime_id=$2 and c.tenant_id=$3 and c.run_id=$4
              and c.signal='cancel' and c.receipt is null")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ctx.run_id).bind(&ctx.step_id)
            .fetch_optional(&self.pool).await.map_err(sql_error)?;
        let Some(row) = row else {
            return Ok(false);
        };
        let command: &str = row.try_get("command_id").map_err(sql_error)?;
        let passive = self.passive(active);
        let expected = identity(active, command, passive)?;
        let proof: Option<&str> = row.try_get("proof").map_err(sql_error)?;
        let legacy: Option<&str> = row.try_get("operation_id").map_err(sql_error)?;
        if let Some(proof) = proof {
            if !passive
                || proof != expected
                || row.try_get::<i64, _>("attempt").map_err(sql_error)? != i64::from(ctx.attempt)
                || row.try_get::<&str, _>("app_command").map_err(sql_error)? != command
            {
                return Err(DurableError::Conflict);
            }
        }
        // Older deployments stored passive application proofs alongside
        // Workflow receipts. Neither representation may mask a conflict.
        if let Some(legacy) = legacy {
            if legacy != expected
                || !row.try_get::<bool, _>("resumable").map_err(sql_error)?
                || row.try_get::<&[u8], _>("body").map_err(sql_error)? != command.as_bytes()
            {
                return Err(DurableError::Conflict);
            }
        } else if proof.is_none() {
            return Err(DurableError::Conflict);
        }
        Ok(true)
    }

    // Also fence a resolver that read the old proof before cancellation won.
    pub(super) async fn fence_wait_completion(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let steps:Vec<String>=sqlx::query_scalar("select object_id from orchestration_workflow_receipts
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and kind='wait_cancel'
            union all select step_id from orchestration_application_cancellations
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&cp.run_id)
            .fetch_all(&mut **tx).await.map_err(sql_error)?;
        let steps = steps.into_iter().collect::<std::collections::BTreeSet<_>>();
        if !steps.is_empty()
            && cp.events.iter().any(|e| {
                e.kind == EventKind::NodeCompleted
                    && e.step_id.as_ref().is_some_and(|step| steps.contains(step))
            })
        {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}
