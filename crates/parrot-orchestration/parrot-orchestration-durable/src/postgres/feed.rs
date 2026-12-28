//! Durable, redacted delivery log. Never used to reconstruct an execution.
use super::*;
use parrot_orchestration_core::{EventEnvelope, EventType};
use parrot_orchestration_runtime::CheckpointStatus;
use sha2::{Digest, Sha256};

fn consumer_id(name: &str) -> Result<(), DurableError> {
    if name.trim().is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
        return Err(DurableError::Conflict);
    }
    Ok(())
}

impl PostgresAtomicDurableStore {
    pub(super) fn timer_event(&self, c: &TimerClaim, kind: EventType) -> EventEnvelope {
        let mut e = self.observation(&c.timer.run_id, kind, &c.timer.timer_id);
        e.worker_id = Some(c.owner.clone());
        e.fencing_token = Some(c.fencing_token);
        e
    }
    pub(super) fn observation(&self, run: &str, kind: EventType, key: &str) -> EventEnvelope {
        let ns = &self.namespace;
        EventEnvelope {
            schema_version: 1,
            event_id: uuid::Uuid::new_v4().to_string(),
            application_id: ns.application_id.clone(),
            runtime_id: ns.runtime_id.clone(),
            tenant_id: ns.tenant_id.clone(),
            run_id: run.to_string(),
            sequence: 0,
            occurred_unix_ms: 0,
            event_type: kind,
            step_id: None,
            node_id: None,
            attempt: None,
            worker_id: None,
            fencing_token: None,
            checkpoint_version: None,
            trace: Default::default(),
            payload: None,
            payload_digest: Sha256::digest(b"null").into(),
            correlation_digest: Sha256::digest(
                serde_json::json!([&ns.application_id, &ns.runtime_id, &ns.tenant_id, run, key])
                    .to_string(),
            )
            .into(),
        }
    }

    // Reserve all affected streams in the same order for concurrent timer batches.
    pub(super) async fn publish_feed(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[EventEnvelope],
    ) -> Result<(), DurableError> {
        if events.is_empty() {
            return Ok(());
        }
        for event in events {
            self.check_run(&event.run_id)?;
        }
        let ns = &self.namespace;
        let count=sqlx::query("with batch as materialized (
              select body->>'run_id' as run_id, body, ord from jsonb_array_elements($4) with ordinality b(body,ord)
            ), heads as (
              insert into orchestration_feed_heads as h(application_id,runtime_id,tenant_id,run_id,last_sequence)
              select $1,$2,$3,run_id,count(*) from batch group by run_id order by run_id
              on conflict(application_id,runtime_id,tenant_id,run_id) do update
                 set last_sequence=h.last_sequence+excluded.last_sequence
              returning run_id,last_sequence
            ), numbered as (
              select run_id,body,last_sequence+1-row_number() over(partition by run_id order by ord desc) as seq
              from batch join heads using(run_id)
            ) insert into orchestration_feed(application_id,runtime_id,tenant_id,run_id,sequence,event_id,body)
              select $1,$2,$3,run_id,seq,(body->>'event_id')::uuid,
                body || jsonb_build_object('sequence',seq,'occurred_unix_ms',floor(extract(epoch from statement_timestamp())*1000)::bigint)
              from numbered")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id)
            .bind(serde_json::to_value(events).map_err(json_error)?)
            .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
        if count != events.len() as u64 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn publish_checkpoint(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
        suffix: &[(String, serde_json::Value)],
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let worker: Option<String> = if cp.fencing_token == 0 {
            None
        } else {
            sqlx::query_scalar(
                "select owner from orchestration_leases where application_id=$1 and runtime_id=$2
                and tenant_id=$3 and lease_key=$4 and fencing_token=$5 for update",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(format!("{RUN_LEASE_PREFIX}{}", cp.run_id))
            .bind(sql_i64_u64(cp.fencing_token, "fence")?)
            .fetch_optional(&mut **tx)
            .await
            .map_err(sql_error)?
        };
        let make = |kind, key: &str| {
            let mut event = self.observation(&cp.run_id, kind, key);
            event.fencing_token = (cp.fencing_token != 0).then_some(cp.fencing_token);
            event.worker_id = worker.clone();
            event.checkpoint_version = Some(cp.checkpoint_version);
            if let Some(a) = &cp.admission {
                event.trace = a.context.trace.clone();
            }
            event
        };
        let mut batch = Vec::with_capacity(suffix.len() + 4);
        if cp.checkpoint_version == 1 && cp.admission.is_some() {
            batch.push(make(EventType::RunAdmitted, &cp.run_id));
            batch.push(make(EventType::RunStarted, &cp.run_id));
        }
        for (key, raw) in suffix {
            let e: OrchestrationEvent = serde_json::from_value(raw.clone()).map_err(json_error)?;
            let mut event = make((&e.kind).into(), key);
            event.payload_digest =
                Sha256::digest(serde_json::to_vec(&e.payload).map_err(json_error)?).into();
            if let Some(step) = &e.step_id {
                event.attempt = key
                    .strip_prefix(step)
                    .and_then(|s| s.strip_prefix(":attempt:"))
                    .and_then(|s| s.split_once(':'))
                    .and_then(|(n, _)| n.parse().ok());
                if let Some(active) = cp.active_nodes.iter().find(|a| a.context.step_id == *step) {
                    event.attempt = event.attempt.or(Some(active.context.attempt));
                    event.trace = active.context.trace.clone();
                }
            }
            event.step_id = e.step_id;
            event.node_id = e.node_id;
            batch.push(event);
        }
        match &cp.status {
            CheckpointStatus::Failed { node_id, .. } => {
                let mut event = make(EventType::RunFailed, &cp.run_id);
                event.node_id = Some(node_id.clone());
                batch.push(event);
            }
            CheckpointStatus::Unknown {
                node_id,
                operation_id,
                ..
            } => {
                let mut event = make(EventType::RunUnknown, operation_id);
                event.node_id = Some(node_id.clone());
                batch.push(event);
            }
            _ => {}
        }
        batch.push(make(EventType::CheckpointWritten, &cp.run_id));
        self.publish_feed(tx, &batch).await
    }

    /// Read up to 1024 lifecycle events strictly after the supplied sequence.
    /// A missing committed event is a conflict, never an empty end-of-stream.
    pub async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        self.check_run(run)?;
        if !(1..=1024).contains(&limit) {
            return Err(DurableError::Conflict);
        }
        let ns = &self.namespace;
        let rows=sqlx::query("select h.last_sequence,f.sequence,f.event_id::text as identity,f.body
            from orchestration_feed_heads h left join lateral (
                select sequence,event_id,body from orchestration_feed
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and sequence>$5 order by sequence limit $6
            ) f on true where h.application_id=$1 and h.runtime_id=$2 and h.tenant_id=$3 and h.run_id=$4 order by f.sequence")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(sql_i64_u64(after,"sequence")?).bind(limit as i64).fetch_all(&self.pool).await.map_err(sql_error)?;
        let head = match rows.first() {
            Some(r) => db_u64(r.try_get("last_sequence").map_err(sql_error)?, "head")?,
            None => 0,
        };
        let expected = head
            .checked_sub(after)
            .ok_or(DurableError::Conflict)?
            .min(limit as u64);
        if expected == 0 {
            return Ok(Vec::new());
        }
        if rows.len() as u64 != expected {
            return Err(DurableError::Conflict);
        }
        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let sequence = after + events.len() as u64 + 1;
            let e: EventEnvelope = serde_json::from_value(row.try_get("body").map_err(sql_error)?)
                .map_err(json_error)?;
            if e.schema_version != 1
                || e.sequence != sequence
                || e.run_id != run
                || e.application_id != ns.application_id
                || e.runtime_id != ns.runtime_id
                || e.tenant_id != ns.tenant_id
                || e.payload.is_some()
                || e.event_id != row.try_get::<String, _>("identity").map_err(sql_error)?
                || sequence as i64 != row.try_get::<i64, _>("sequence").map_err(sql_error)?
            {
                return Err(DurableError::Conflict);
            }
            events.push(e);
        }
        Ok(events)
    }

    /// Follow one consumer with at most one unacknowledged delivery per stream.
    /// Reconnecting before ack redelivers the same identity. Each logical
    /// consumer should use one stream or deduplicate by event id.
    pub async fn stream_feed(
        &self,
        run: &str,
        consumer: &str,
        output: tokio::sync::mpsc::Sender<EventEnvelope>,
        stop: &parrot_orchestration_runtime::CancellationHandle,
    ) -> Result<(), DurableError> {
        self.check_run(run)?;
        consumer_id(consumer)?;
        let follow = async {
            let mut sent = 0;
            loop {
                let cursor = self.feed_cursor(run, consumer).await?;
                if cursor >= sent {
                    if let Some(event) = self.read_feed(run, cursor, 1).await?.pop() {
                        sent = event.sequence;
                        if output.send(event).await.is_err() {
                            return Ok(());
                        }
                        continue;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            biased;
            _=stop.cancelled()=>Ok(()),
            _=output.closed()=>Ok(()),
            result=follow=>result,
        }
    }

    /// Last contiguous sequence acknowledged by a named consumer, initially zero.
    pub async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.check_run(run)?;
        consumer_id(consumer)?;
        let ns = &self.namespace;
        let seq:Option<i64>=sqlx::query_scalar("select sequence from orchestration_feed_acks
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and consumer=$5")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(consumer)
            .fetch_optional(&self.pool).await.map_err(sql_error)?;
        db_u64(seq.unwrap_or(0), "feed cursor")
    }

    /// Advance exactly one event. Retrying the current acknowledgement is idempotent.
    pub async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.check_run(run)?;
        consumer_id(consumer)?;
        let ns = &self.namespace;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let valid:bool=sqlx::query_scalar("select exists(select from orchestration_feed
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and sequence=$5 and event_id::text=$6
            and body->>'event_id'=$6 and body->>'sequence'=$5::bigint::text)")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(sql_i64_u64(sequence,"sequence")?).bind(event_id).fetch_one(&mut *tx).await.map_err(sql_error)?;
        if !valid {
            return Err(DurableError::Conflict);
        }
        let sql = if sequence == 1 {
            "insert into orchestration_feed_acks as c(application_id,runtime_id,tenant_id,run_id,consumer,sequence)
             values($1,$2,$3,$4,$5,$6) on conflict(application_id,runtime_id,tenant_id,run_id,consumer)
             do update set sequence=excluded.sequence where c.sequence=1"
        } else {
            "update orchestration_feed_acks set sequence=$6 where application_id=$1 and runtime_id=$2
                and tenant_id=$3 and run_id=$4 and consumer=$5 and sequence between $6-1 and $6"
        };
        let count = sqlx::query(sql)
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(run)
            .bind(consumer)
            .bind(sql_i64_u64(sequence, "sequence")?)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?
            .rows_affected();
        if count != 1 {
            return Err(DurableError::Conflict);
        }
        self.finish_write(
            tx,
            "feed-ack",
            &serde_json::json!([run, consumer, event_id]).to_string(),
            sequence,
        )
        .await
    }
}
