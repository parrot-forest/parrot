use super::*;
use crate::{event_digest, EventConsumer, StoredEventClaim, INPUT_PREFIX};
use parrot_orchestration_core::{EventKind, NodeContext};
use parrot_workflow_core::{ExternalEvent, ExternalEventClaim, ExternalEventInbox};

/// Tenant-scoped inbox. A workflow must use the matching PostgreSQL
/// checkpoint store so consumption and step completion share a transaction.
#[derive(Clone)]
pub struct PostgresExternalEventInbox {
    store: PostgresAtomicDurableStore,
    ttl: i64,
}

impl PostgresExternalEventInbox {
    pub fn new(store: PostgresAtomicDurableStore, ttl_ms: u64) -> Result<Self, DurableError> {
        store.check_namespace()?;
        let ttl = i64::try_from(ttl_ms).map_err(|_| DurableError::Conflict)?;
        if ttl == 0 || ttl > i64::MAX / 2 {
            return Err(DurableError::Conflict);
        }
        Ok(Self { store, ttl })
    }
    fn tenant(&self, id: &str) -> Result<&DurableNamespace, String> {
        let ns = self.store.namespace();
        if id != ns.tenant_id {
            return Err("inbox tenant mismatch".into());
        }
        Ok(ns)
    }

    async fn reserve(
        &self,
        tenant: &str,
        kind: &str,
        key: &str,
        ctx: Option<&NodeContext>,
    ) -> Result<Option<ExternalEventClaim>, String> {
        let ns = self.tenant(tenant)?;
        let mut tx = self.store.pool.begin().await.map_err(db)?;
        let consumer = ctx.map(EventConsumer::from);
        let cp = if let Some(ctx) = ctx {
            if ctx.application_id != ns.application_id || ctx.runtime_id != ns.runtime_id {
                return Err("inbox namespace mismatch".into());
            }
            self.store.check_run(&ctx.run_id).map_err(db)?;
            self.store
                .lock_run(&mut tx, &ctx.run_id)
                .await
                .map_err(db)?;
            let cancelled:bool=sqlx::query_scalar("select exists(select from orchestration_workflow_receipts
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and kind='wait_cancel' and object_id=$5)")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(tenant).bind(&ctx.run_id).bind(&ctx.step_id)
                .fetch_one(&mut *tx).await.map_err(db)?;
            if cancelled {
                return Err("cancelled workflow event wait".into());
            }
            Some(
                self.store
                    .prior_input_checkpoint(&mut tx, &ctx.run_id)
                    .await
                    .map_err(db)?,
            )
        } else {
            None
        };
        let id = format!("{INPUT_PREFIX}{}", uuid::Uuid::new_v4());
        if ctx.is_some() {
            sqlx::query("savepoint before_inbox_claim")
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        let row = sqlx::query("with ready as (
            select event_id from orchestration_inbox
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and event_type=$4 and correlation_key=$5
            and not consumed and expires <= floor(extract(epoch from clock_timestamp())*1000)::bigint
            order by position limit 1 for update skip locked)
            update orchestration_inbox set receipt=$6,consumer=$7,
              expires=floor(extract(epoch from clock_timestamp())*1000)::bigint+$8
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and event_id=(select event_id from ready)
            returning body,expires,digest,event_id")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(tenant).bind(kind).bind(key)
            .bind(&id).bind(consumer.as_ref().map(serde_json::to_value).transpose().map_err(db)?)
            .bind(self.ttl).fetch_optional(&mut *tx).await.map_err(db)?;
        let Some(row) = row else { return Ok(None) };
        let checked = (|| -> Result<StoredEventClaim, String> {
            let event: ExternalEvent =
                serde_json::from_value(row.try_get("body").map_err(db)?).map_err(db)?;
            if event_digest(&event)?.as_slice() != row.get::<Vec<u8>, _>("digest")
                || event.tenant_id != tenant
                || event.event_type != kind
                || event.correlation_key != key
                || event.event_id != row.get::<String, _>("event_id")
            {
                return Err("inbox event integrity mismatch".into());
            }
            let record = StoredEventClaim {
                claim: ExternalEventClaim {
                    claim_id: id,
                    event,
                    expires_unix_ms: row.get::<i64, _>("expires") as u64,
                },
                consumer,
            };
            if cp.as_ref().is_some_and(|old| !record.matches_step(old)) {
                return Err("workflow checkpoint step mismatch".into());
            }
            Ok(record)
        })();
        let record = match checked {
            Ok(record) => record,
            Err(reason) => {
                if let (Some(ctx), Some(cp)) = (ctx, cp) {
                    sqlx::query("rollback to savepoint before_inbox_claim")
                        .execute(&mut *tx)
                        .await
                        .map_err(db)?;
                    let key: String = row.try_get("event_id").map_err(db)?;
                    let mut event =
                        self.store
                            .observation(&ctx.run_id, EventType::ExternalEventRejected, &key);
                    event.checkpoint_version = Some(cp.checkpoint_version);
                    event.node_id = Some(ctx.node_id.clone());
                    event.step_id = Some(ctx.step_id.clone());
                    event.attempt = Some(ctx.attempt);
                    event.trace = ctx.trace.clone();
                    self.store
                        .publish_feed(&mut tx, &[event])
                        .await
                        .map_err(db)?;
                    self.store
                        .finish_write(tx, "inbox-reject", &key, cp.checkpoint_version)
                        .await
                        .map_err(db)?;
                }
                return Err(reason);
            }
        };
        self.store
            .finish_write(
                tx,
                "inbox-claim",
                &record.claim.event.event_id,
                record.claim.expires_unix_ms,
            )
            .await
            .map_err(db)?;
        Ok(Some(record.claim))
    }
}

fn db(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[async_trait]
impl ExternalEventInbox for PostgresExternalEventInbox {
    async fn publish(&self, event: ExternalEvent) -> Result<(), String> {
        let ns = self.tenant(&event.tenant_id)?;
        if [&event.event_id, &event.event_type, &event.correlation_key]
            .iter()
            .any(|v| v.trim().is_empty())
        {
            return Err("invalid event identity".into());
        }
        let result = sqlx::query(
            "insert into orchestration_inbox
            (application_id,runtime_id,tenant_id,event_id,event_type,correlation_key,body,digest)
            values($1,$2,$3,$4,$5,$6,$7,$8)
            on conflict(application_id,runtime_id,tenant_id,event_id) do update
            set digest=excluded.digest where orchestration_inbox.digest=excluded.digest",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&event.tenant_id)
        .bind(&event.event_id)
        .bind(&event.event_type)
        .bind(&event.correlation_key)
        .bind(serde_json::to_value(&event).map_err(db)?)
        .bind(event_digest(&event)?.as_slice())
        .execute(&self.store.pool)
        .await
        .map_err(|e| {
            db(self
                .store
                .write_error("inbox-publish", &event.event_id, 0, e))
        })?;
        if result.rows_affected() != 1 {
            return Err("conflicting event identity".into());
        }
        Ok(())
    }

    async fn take(
        &self,
        tenant: &str,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEvent>, String> {
        let Some(claim) = self.claim(tenant, kind, key).await? else {
            return Ok(None);
        };
        self.ack(&claim).await?;
        Ok(Some(claim.event))
    }

    async fn claim(
        &self,
        tenant: &str,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        self.reserve(tenant, kind, key, None).await
    }

    async fn claim_for_step(
        &self,
        ctx: &NodeContext,
        kind: &str,
        key: &str,
    ) -> Result<Option<ExternalEventClaim>, String> {
        self.reserve(&ctx.tenant_id, kind, key, Some(ctx)).await
    }

    fn receipt_id(&self, claim: &ExternalEventClaim) -> Option<String> {
        Some(claim.claim_id.clone())
    }

    async fn ack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let ns = self.tenant(&claim.event.tenant_id)?;
        let result=sqlx::query("update orchestration_inbox set consumed=true,body=null,consumer=null
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and event_id=$4 and receipt=$5 and digest=$6 and expires=$7
            and (consumed or (consumer is null and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint))")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&claim.event.event_id)
            .bind(&claim.claim_id).bind(event_digest(&claim.event)?.as_slice()).bind(claim.expires_unix_ms as i64)
            .execute(&self.store.pool).await.map_err(|e|db(self.store.write_error("inbox-ack",&claim.claim_id,0,e)))?;
        if result.rows_affected() != 1 {
            return Err("stale or uncommitted event claim".into());
        }
        Ok(())
    }

    async fn nack(&self, claim: &ExternalEventClaim) -> Result<(), String> {
        let ns = self.tenant(&claim.event.tenant_id)?;
        let result=sqlx::query("update orchestration_inbox set receipt=null,expires=0,consumer=null
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and event_id=$4 and receipt=$5 and digest=$6 and expires=$7
            and not consumed and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&claim.event.event_id)
            .bind(&claim.claim_id).bind(event_digest(&claim.event)?.as_slice()).bind(claim.expires_unix_ms as i64)
            .execute(&self.store.pool).await.map_err(|e|db(self.store.write_error("inbox-nack",&claim.claim_id,0,e)))?;
        if result.rows_affected() != 1 {
            return Err("stale or consumed event claim".into());
        }
        Ok(())
    }
}

impl PostgresAtomicDurableStore {
    pub(super) async fn prior_input_checkpoint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
    ) -> Result<RunCheckpoint, DurableError> {
        Ok(self.prior_input_header(tx, run).await?.0)
    }

    async fn prior_input_header(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
    ) -> Result<(RunCheckpoint, Option<history::History>), DurableError> {
        let ns = &self.namespace;
        let raw=sqlx::query_scalar("select checkpoint from orchestration_runs where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        history::header(raw)
    }

    // Caller owns the run lock. A failed checkpoint, lease or outbox write
    // rolls back the input consumption in the same database transaction.
    pub(super) async fn consume_inputs(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        fn input(e: &OrchestrationEvent) -> bool {
            e.kind == EventKind::ExternalEventAccepted && e.event_id.starts_with(INPUT_PREFIX)
        }
        if !cp.events.iter().any(input) {
            return Ok(());
        }
        let ns = &self.namespace;
        let (old, reference) = self.prior_input_header(tx, &cp.run_id).await?;
        if old.run_id != cp.run_id || cp.flow_id != old.flow_id {
            return Err(DurableError::Conflict);
        }
        let offset = match reference {
            Some(history) => {
                let offset = self.relative_offset(history.count)?;
                history.verify_view(
                    cp.events.get(..offset).ok_or(DurableError::Conflict)?,
                    self.window.as_deref(),
                )?;
                offset
            }
            None if cp.events.starts_with(&old.events) => old.events.len(),
            None => return Err(DurableError::Conflict),
        };
        let mut steps = std::collections::BTreeSet::new();
        for event in &cp.events[offset..] {
            if !input(event) {
                continue;
            }
            if old.checkpoint_version.checked_add(1) != Some(cp.checkpoint_version)
                || !steps.insert(event.step_id.as_ref().ok_or(DurableError::Conflict)?)
            {
                return Err(DurableError::Conflict);
            }
            let row=sqlx::query("select body,consumer,digest,expires,event_id from orchestration_inbox
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and receipt=$4 and not consumed and consumer is not null for update")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(&event.event_id)
                .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
            let consumer: EventConsumer =
                serde_json::from_value(row.try_get("consumer").map_err(sql_error)?)
                    .map_err(json_error)?;
            let body: ExternalEvent =
                serde_json::from_value(row.try_get("body").map_err(sql_error)?)
                    .map_err(json_error)?;
            if body.tenant_id != ns.tenant_id
                || consumer.application != ns.application_id
                || consumer.runtime != ns.runtime_id
                || body.event_id != row.get::<String, _>("event_id")
                || event_digest(&body).map_err(DurableError::Store)?.as_slice()
                    != row.get::<Vec<u8>, _>("digest")
            {
                return Err(DurableError::Conflict);
            }
            let record = StoredEventClaim {
                claim: ExternalEventClaim {
                    event: body,
                    claim_id: event.event_id.clone(),
                    expires_unix_ms: row.get::<i64, _>("expires") as u64,
                },
                consumer: Some(consumer),
            };
            if !record.matches_step(&old)
                || !record.committed(cp)
                || cp
                    .events
                    .iter()
                    .filter(|e| e.event_id == event.event_id)
                    .count()
                    != 1
            {
                return Err(DurableError::Conflict);
            }
            let result = sqlx::query(
                "update orchestration_inbox set consumed=true,body=null,consumer=null
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and receipt=$4
                and expires>floor(extract(epoch from clock_timestamp())*1000)::bigint",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(&event.event_id)
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
            if result.rows_affected() != 1 {
                return Err(DurableError::Conflict);
            }
        }
        Ok(())
    }
}
