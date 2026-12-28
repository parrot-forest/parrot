//! Production run admission. A queued operation owns its id until the first
//! checkpoint durably assumes responsibility, even across a controller exit.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartState {
    Queued,
    Started,
    Cancelled,
    Expired,
    Rejected,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartTicket {
    pub run_id: String,
    /// Stable sequence number, not a count of preceding waiters.
    pub position: u64,
    pub expires_unix_ms: u64,
    pub state: StartState,
}

#[derive(Clone)]
pub(super) struct Claim {
    pub position: i64,
    pub seal: Vec<u8>,
    pub digest: Vec<u8>,
    pub deadline: i64,
    pub expires: i64,
}

impl PostgresAtomicDurableStore {
    // Run and profile locks are already held. A live earlier lease either
    // consumes capacity or is about to write its first checkpoint.
    pub(super) async fn start_turn(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        claim: Option<&Claim>,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<bool, DurableError> {
        let ns = &self.namespace;
        let own=sqlx::query("select position,priority,classes,digest,expires,deadline,seal,
                status='queued' and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint as valid
                from orchestration_starts where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?;
        let (priority, position, classes) = match (claim, own) {
            (Some(c), Some(row))
                if row.try_get::<bool, _>("valid").map_err(sql_error)?
                    && row.try_get::<i64, _>("position").map_err(sql_error)? == c.position
                    && row.try_get::<Vec<u8>, _>("seal").map_err(sql_error)? == c.seal
                    && row.try_get::<Vec<u8>, _>("digest").map_err(sql_error)? == c.digest
                    && row.try_get::<i64, _>("expires").map_err(sql_error)? == c.expires
                    && row.try_get::<i64, _>("deadline").map_err(sql_error)? == c.deadline =>
            {
                (
                    row.try_get::<i64, _>("priority").map_err(sql_error)?,
                    c.position,
                    Some(
                        row.try_get::<Vec<String>, _>("classes")
                            .map_err(sql_error)?,
                    ),
                )
            }
            (None, None) => {
                let classes = runtime
                    .flow()
                    .nodes
                    .iter()
                    .map(|node| {
                        node.resource_request()
                            .ok()
                            .flatten()
                            .map(|r| r.class)
                            .ok_or(DurableError::Conflict)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                (i64::MAX, i64::MAX, Some(classes))
            }
            _ => return Err(DurableError::Conflict),
        };
        sqlx::query_scalar("select not exists(select from orchestration_starts s
             where application_id=$1 and runtime_id=$2 and status='queued'
               and (priority,position)<($3,$4) and ($5::text[] is null or classes && $5)
               and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint
               and not exists(select from orchestration_leases l where l.application_id=s.application_id
                 and l.runtime_id=s.runtime_id and l.tenant_id=s.tenant_id and l.lease_key=$6||s.run_id
                 and l.expires_unix_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint))")
           .bind(&ns.application_id).bind(&ns.runtime_id).bind(priority).bind(position).bind(classes)
           .bind(RUN_LEASE_PREFIX).fetch_one(&mut **tx).await.map_err(sql_error)
    }

    // Same transaction as the very first checkpoint. A successful cancel or
    // elapsed queue deadline must roll back all checkpoint effects.
    pub(super) async fn commit_start(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let Some(c) = &self.start_claim else {
            return Ok(());
        };
        let changed=sqlx::query("update orchestration_starts set status='started',body=null
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
              and status='queued' and position=$5 and digest=$6 and expires=$7 and deadline=$8 and seal=$9
              and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&ns.run_id)
            .bind(c.position).bind(&c.digest).bind(c.expires).bind(c.deadline).bind(&c.seal)
            .execute(&mut **tx).await.map_err(sql_error)?;
        if changed.rows_affected() != 1 {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}
