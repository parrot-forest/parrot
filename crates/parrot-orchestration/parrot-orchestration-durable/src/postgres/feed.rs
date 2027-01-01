//! Durable, redacted delivery log. Never used to reconstruct an execution.
use super::*;
use parrot_orchestration_core::{EventEnvelope, EventType};
use parrot_orchestration_runtime::CheckpointStatus;
use sha2::{Digest, Sha256};
mod archive;
use parrot_orchestration_runtime::feed::{consumer_id, EventFeed};
pub use parrot_orchestration_runtime::feed::{FeedPage, FeedSnapshot};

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
        self.publish_feed_before(tx, events, None).await
    }

    // SKIP LOCKED consumers may take over as soon as a timer operation
    // returns. Do not defer releasing their rows to the pool's cleanup task.
    pub(super) async fn publish_timer_feed<'c>(
        &self,
        mut tx: Transaction<'c, Postgres>,
        events: &[EventEnvelope],
        expiry: Option<i64>,
    ) -> Result<Transaction<'c, Postgres>, DurableError> {
        if let Err(error) = self.publish_feed_before(&mut tx, events, expiry).await {
            tx.rollback().await.map_err(sql_error)?;
            return Err(error);
        }
        Ok(tx)
    }

    pub(super) async fn publish_feed_before(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[EventEnvelope],
        expires_unix_ms: Option<i64>,
    ) -> Result<(), DurableError> {
        if events.is_empty() {
            return Ok(());
        }
        for event in events {
            self.check_run(&event.run_id)?;
        }
        let ns = &self.namespace;
        // Read the database clock after the INSERT has drained, including any
        // wait on a feed head. A stale writer must roll back the whole batch.
        let (count, finished): (i64, i64) = sqlx::query_as("with batch as materialized (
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
            ), written as (
              insert into orchestration_feed(application_id,runtime_id,tenant_id,run_id,sequence,event_id,body)
              select $1,$2,$3,run_id,seq,(body->>'event_id')::uuid,
                body || jsonb_build_object('sequence',seq,'occurred_unix_ms',floor(extract(epoch from statement_timestamp())*1000)::bigint)
              from numbered returning 1
            ) select count(*),floor(extract(epoch from clock_timestamp())*1000)::bigint from written")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id)
            .bind(serde_json::to_value(events).map_err(json_error)?)
            .fetch_one(&mut **tx).await.map_err(sql_error)?;
        if count != events.len() as i64 {
            return Err(DurableError::Conflict);
        }
        if expires_unix_ms.is_some_and(|expiry| finished >= expiry) {
            return Err(DurableError::Fenced);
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
        match self.feed_page(run, after, limit, true).await? {
            FeedPage::Events(events) => Ok(events),
            FeedPage::CursorExpired(_) => Err(DurableError::Conflict),
        }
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
        EventFeed::stream_feed(self, run, consumer, output, stop).await
    }

    // Read the three watermarks in a single statement. A fully archived feed
    // has no hot rows and its snapshot is the only evidence for the head.
    async fn feed_bounds(
        &self,
        conn: &mut sqlx::PgConnection,
        run: &str,
        consumer: Option<&str>,
    ) -> Result<(u64, u64), DurableError> {
        let ns = &self.namespace;
        let (head, live, archived, cursor): (i64, i64, i64, i64) = sqlx::query_as(
            "select
                coalesce((select last_sequence from orchestration_feed_heads
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4),0),
                coalesce((select sequence from orchestration_feed
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                    order by sequence desc limit 1),0),
                coalesce((select through from orchestration_feed_snapshots
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4),0),
                coalesce((select sequence from orchestration_feed_acks
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and consumer=$5),0)",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .bind(consumer)
        .fetch_one(conn)
        .await
        .map_err(sql_error)?;
        if head != live.max(archived) || cursor > head {
            return Err(DurableError::Conflict);
        }
        Ok((db_u64(head, "feed head")?, db_u64(cursor, "feed cursor")?))
    }

    /// Last contiguous sequence acknowledged by a named consumer, initially zero.
    pub async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.check_run(run)?;
        consumer_id(consumer)?;
        let mut conn = self.pool.acquire().await.map_err(sql_error)?;
        Ok(self.feed_bounds(&mut conn, run, Some(consumer)).await?.1)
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
        let after = sequence.checked_sub(1).ok_or(DurableError::Conflict)?;
        let event = self
            .read_feed(run, after, 1)
            .await?
            .pop()
            .ok_or(DurableError::Conflict)?;
        if event.sequence != sequence || event.event_id != event_id {
            return Err(DurableError::Conflict);
        }
        let ns = &self.namespace;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let (head, _) = self.feed_bounds(&mut tx, run, Some(consumer)).await?;
        if sequence > head {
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

#[async_trait]
impl EventFeed for PostgresAtomicDurableStore {
    fn feed_namespace(&self) -> Option<&DurableNamespace> {
        Some(self.namespace())
    }
    async fn read_feed(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        self.read_feed(run, after, limit).await
    }
    async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        self.read_feed_page(run, after, limit).await
    }
    async fn feed_cursor(&self, run: &str, consumer: &str) -> Result<u64, DurableError> {
        self.feed_cursor(run, consumer).await
    }
    async fn ack_feed(
        &self,
        run: &str,
        consumer: &str,
        sequence: u64,
        event_id: &str,
    ) -> Result<(), DurableError> {
        self.ack_feed(run, consumer, sequence, event_id).await
    }
    async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.ack_feed_snapshot(run, consumer, expected, snapshot)
            .await
    }
}
