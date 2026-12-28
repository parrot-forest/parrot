//! Retained subscription prefixes. Recovery history is never renumbered.
use super::*;
use crate::postgres::retention::Binding;
use serde::{Deserialize, Serialize};

const SEGMENT: i64 = 128;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeedSnapshot {
    pub schema_version: u32,
    pub through: u64,
    pub counts: BTreeMap<EventType, u64>,
    pub latest: BTreeMap<EventType, EventEnvelope>,
    pub prefix_digest: [u8; 32],
}
#[derive(Clone, Debug, PartialEq)]
pub enum FeedPage {
    Events(Vec<EventEnvelope>),
    CursorExpired(Box<FeedSnapshot>),
}

impl Default for FeedSnapshot {
    fn default() -> Self {
        Self {
            schema_version: 1,
            through: 0,
            counts: BTreeMap::new(),
            latest: BTreeMap::new(),
            prefix_digest: [0; 32],
        }
    }
}

fn validate(
    ns: &DurableNamespace,
    run: &str,
    e: &EventEnvelope,
    n: u64,
) -> Result<(), DurableError> {
    if e.schema_version != 1
        || e.application_id != ns.application_id
        || e.runtime_id != ns.runtime_id
        || e.tenant_id != ns.tenant_id
        || e.run_id != run
        || e.sequence != n
        || n == 0
        || e.payload.is_some()
        || uuid::Uuid::parse_str(&e.event_id).is_err()
    {
        return Err(DurableError::Conflict);
    }
    Ok(())
}

impl FeedSnapshot {
    fn extend(&mut self, event: EventEnvelope) -> Result<(), DurableError> {
        if self.through.checked_add(1) != Some(event.sequence) {
            return Err(DurableError::Conflict);
        }
        self.through = event.sequence;
        self.prefix_digest = Sha256::new()
            .chain_update(self.prefix_digest)
            .chain_update(serde_json::to_vec(&event).map_err(json_error)?)
            .finalize()
            .into();
        *self.counts.entry(event.event_type).or_default() += 1;
        self.latest.insert(event.event_type, event);
        Ok(())
    }
    fn decode(row: &PgRow, ns: &DurableNamespace, run: &str) -> Result<Self, DurableError> {
        let bytes: Vec<u8> = row.try_get("body").map_err(sql_error)?;
        let digest: Vec<u8> = row.try_get("digest").map_err(sql_error)?;
        if Sha256::digest(&bytes)[..] != digest {
            return Err(DurableError::Conflict);
        }
        let saved: Self = serde_json::from_slice(&bytes).map_err(json_error)?;
        if saved.schema_version != 1
            || saved.through != db_u64(row.try_get("through").map_err(sql_error)?, "through")?
            || saved
                .counts
                .values()
                .try_fold(0u64, |n, v| n.checked_add(*v))
                != Some(saved.through)
            || saved.latest.len() != saved.counts.len()
            || saved.latest.values().map(|e| e.sequence).max() != Some(saved.through)
        {
            return Err(DurableError::Conflict);
        }
        for (kind, e) in &saved.latest {
            validate(ns, run, e, e.sequence)?;
            if e.event_type != *kind || !saved.counts.get(kind).is_some_and(|n| *n > 0) {
                return Err(DurableError::Conflict);
            }
        }
        Ok(saved)
    }
}

fn key(
    binding: &Binding,
    ns: &DurableNamespace,
    run: &str,
    first: i64,
    digest: [u8; 32],
) -> [u8; 32] {
    Sha256::digest(
        serde_json::json!([
            "parrot:feed:v1",
            binding.policy.archive_uri,
            ns.application_id,
            ns.runtime_id,
            ns.tenant_id,
            run,
            first,
            digest
        ])
        .to_string(),
    )
    .into()
}

impl PostgresAtomicDurableStore {
    async fn snapshot(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
    ) -> Result<FeedSnapshot, DurableError> {
        let ns = &self.namespace;
        let row = sqlx::query(
            "select through,body,digest from orchestration_feed_snapshots
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_optional(&mut **tx)
        .await
        .map_err(sql_error)?;
        row.map(|r| FeedSnapshot::decode(&r, ns, run))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    async fn segment(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
        at: u64,
        through: u64,
    ) -> Result<Vec<EventEnvelope>, DurableError> {
        let ns = &self.namespace;
        let row=sqlx::query("select first_sequence,last_sequence,digest,p.policy->>'archive_uri' as archive_uri
            from orchestration_feed_segments join orchestration_event_retention p using(application_id,runtime_id,tenant_id)
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and first_sequence<=$5 and last_sequence>=$5
            order by first_sequence desc limit 1")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(sql_i64_u64(at,"at")?)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let binding = self.reader_binding(&row)?;
        let first: i64 = row.try_get("first_sequence").map_err(sql_error)?;
        let end: i64 = row.try_get("last_sequence").map_err(sql_error)?;
        let digest: [u8; 32] = row
            .try_get::<Vec<u8>, _>("digest")
            .map_err(sql_error)?
            .try_into()
            .map_err(|_| DurableError::Conflict)?;
        let body = binding
            .fetch(key(binding, ns, run, first, digest), digest)
            .await?;
        let events: Vec<EventEnvelope> = serde_json::from_slice(&body).map_err(json_error)?;
        if first < 1
            || end as u64 > through
            || events.len() as i64 != end - first + 1
            || events.is_empty()
        {
            return Err(DurableError::Conflict);
        }
        for (i, e) in events.iter().enumerate() {
            validate(ns, run, e, first as u64 + i as u64)?;
        }
        Ok(events)
    }

    /// Return an explicit monitoring snapshot when the requested position is
    /// outside the live log. For lossless delivery use read_feed or stream_feed.
    pub async fn read_feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
    ) -> Result<FeedPage, DurableError> {
        self.feed_page(run, after, limit, false).await
    }

    pub(super) async fn feed_page(
        &self,
        run: &str,
        after: u64,
        limit: usize,
        replay: bool,
    ) -> Result<FeedPage, DurableError> {
        self.check_run(run)?;
        if !(1..=1024).contains(&limit) {
            return Err(DurableError::Conflict);
        }
        let ns = &self.namespace;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level repeatable read, read only")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        let head: Option<i64> = sqlx::query_scalar(
            "select last_sequence from orchestration_feed_heads
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let head = db_u64(head.unwrap_or(0), "head")?;
        let snap = self.snapshot(&mut tx, run).await?;
        if snap.through > head || after > head {
            return Err(DurableError::Conflict);
        }
        if after < snap.through && !replay {
            return Ok(FeedPage::CursorExpired(Box::new(snap)));
        }
        let end = head.min(after + limit as u64);
        let mut pos = after;
        let mut events = Vec::with_capacity((end - after) as usize);
        while pos < end.min(snap.through) {
            let batch = self.segment(&mut tx, run, pos + 1, snap.through).await?;
            for e in batch {
                if e.sequence <= pos {
                    continue;
                }
                if e.sequence > end {
                    break;
                }
                pos = e.sequence;
                events.push(e);
            }
        }
        if pos < end {
            let rows=sqlx::query("select sequence,event_id::text as identity,body from orchestration_feed
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and sequence>$5 and sequence<=$6 order by sequence")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(pos as i64).bind(end as i64)
                .fetch_all(&mut *tx).await.map_err(sql_error)?;
            for row in rows {
                pos += 1;
                events.push(self.feed_record(&row, run, pos)?);
            }
        }
        if pos != end {
            return Err(DurableError::Conflict);
        }
        tx.commit().await.map_err(sql_error)?;
        Ok(FeedPage::Events(events))
    }

    fn feed_record(&self, row: &PgRow, run: &str, n: u64) -> Result<EventEnvelope, DurableError> {
        let e: EventEnvelope =
            serde_json::from_value(row.try_get("body").map_err(sql_error)?).map_err(json_error)?;
        validate(&self.namespace, run, &e, n)?;
        if row.try_get::<i64, _>("sequence").map_err(sql_error)? != n as i64
            || row.try_get::<String, _>("identity").map_err(sql_error)? != e.event_id
        {
            return Err(DurableError::Conflict);
        }
        Ok(e)
    }

    /// Advance a snapshot consumer only after the exact summary was applied.
    /// This deliberately skips individual business events, never use it to
    /// acknowledge payments or other per-event work.
    pub async fn ack_feed_snapshot(
        &self,
        run: &str,
        consumer: &str,
        expected: u64,
        snapshot: &FeedSnapshot,
    ) -> Result<(), DurableError> {
        self.check_run(run)?;
        consumer_id(consumer)?;
        if expected >= snapshot.through {
            return Err(DurableError::Conflict);
        }
        let ns = &self.namespace;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let row = sqlx::query(
            "select through,body,digest from orchestration_feed_snapshots
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for share",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        if FeedSnapshot::decode(&row, ns, run)? != *snapshot {
            return Err(DurableError::Conflict);
        }
        let count=sqlx::query("insert into orchestration_feed_acks as c(application_id,runtime_id,tenant_id,run_id,consumer,sequence)
            select $1,$2,$3,$4,$5,$6 where $7::bigint=0 or exists(select from orchestration_feed_acks
              where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and consumer=$5)
            on conflict(application_id,runtime_id,tenant_id,run_id,consumer) do update set sequence=excluded.sequence
            where c.sequence=$7 or c.sequence=excluded.sequence")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(consumer)
            .bind(sql_i64_u64(snapshot.through,"through")?).bind(sql_i64_u64(expected,"expected")?)
            .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
        if count != 1 {
            return Err(DurableError::Conflict);
        }
        self.finish_write(
            tx,
            "feed-snapshot-ack",
            &serde_json::json!([run, consumer]).to_string(),
            snapshot.through,
        )
        .await
    }

    pub(in crate::postgres) async fn archive_feed(
        &self,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<u64, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        let binding = self.archive.as_ref().ok_or(DurableError::Conflict)?;
        let policy = &binding.policy;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let Some(row) = self
            .lock_completed_candidate(&mut tx, config, runtime, true)
            .await?
        else {
            return Ok(0);
        };
        let (cp, history) = history::header(self.checkpoint_body(run, &row).await?)?;
        if !cp.completed
            || cp.status != CheckpointStatus::Completed
            || cp.run_id != *run
            || cp.flow_id != runtime.flow().id
            || cp.flow_version != runtime.flow().version
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
            || cp.checkpoint_version
                != db_u64(
                    row.try_get("checkpoint_version").map_err(sql_error)?,
                    "version",
                )?
            || cp.fencing_token
                != db_u64(row.try_get("fencing_token").map_err(sql_error)?, "fence")?
            || !cp.pending.is_empty()
            || !cp.active_nodes.is_empty()
        {
            return Err(DurableError::Conflict);
        }
        let count = history.ok_or(DurableError::Conflict)?.count;
        let age: i64 = row.try_get("age").map_err(sql_error)?;
        if age < i64::from(policy.event_days) {
            return Ok(0);
        }
        let ready:bool=sqlx::query_scalar("select
            (select count(*)=$5 and bool_and(event ? 'segment_v1') from orchestration_events
              where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)
            and exists(select from orchestration_event_segments where application_id=$1 and runtime_id=$2 and tenant_id=$3
              and run_id=$4 and start_sequence=0)
            and not exists(select from orchestration_outbox where application_id=$1 and runtime_id=$2
              and tenant_id=$3 and source_run_id=$4 and not delivered)")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(sql_i64_usize(count,"count")?).fetch_one(&mut *tx).await.map_err(sql_error)?;
        if !ready {
            return Ok(0);
        }
        let (head,now):(i64,i64)=sqlx::query_as("select last_sequence,floor(extract(epoch from clock_timestamp())*1000)::bigint
            from orchestration_feed_heads h join orchestration_event_retention p using(application_id,runtime_id,tenant_id)
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and p.policy=$5 and p.revision=$6
            for share of p for update of h")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(serde_json::to_value(policy).map_err(json_error)?).bind(binding.revision)
            .fetch_optional(&mut *tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let mut snap = self.snapshot(&mut tx, run).await?;
        let before = sql_i64_u64(snap.through, "through")?;
        let rows=sqlx::query("select sequence,event_id::text as identity,body from orchestration_feed
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 order by sequence limit $5 for update")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(SEGMENT)
            .fetch_all(&mut *tx).await.map_err(sql_error)?;
        if (head - before).min(SEGMENT) != rows.len() as i64 {
            return Err(DurableError::Conflict);
        }
        let mut events = Vec::new();
        for row in rows {
            let event = self.feed_record(&row, run, snap.through + 1)?;
            let extra = match event.event_type {
                EventType::NodeUnknown | EventType::RunUnknown => policy.unknown_days,
                EventType::DecisionEvaluated
                | EventType::MigrationApplied
                | EventType::GraphDeployed
                | EventType::CommandClaimed
                | EventType::CommandSettled
                | EventType::HumanTaskCreated
                | EventType::HumanTaskCompleted
                | EventType::HumanTaskCancelled
                | EventType::CompensationStarted
                | EventType::CompensationCompleted
                | EventType::CompensationFailed
                | EventType::CompensationManualIntervention => policy.audit_days,
                _ => 0,
            };
            let days = i64::from(
                config
                    .event_cursor_retention_days
                    .max(policy.event_days)
                    .max(extra),
            );
            if event.occurred_unix_ms == 0 {
                return Err(DurableError::Conflict);
            }
            if age < days
                || now - sql_i64_u64(event.occurred_unix_ms, "timestamp")? < days * 86_400_000
            {
                break;
            }
            snap.extend(event.clone())?;
            events.push(event);
        }
        if events.is_empty() {
            return Ok(0);
        }
        let bytes = serde_json::to_vec(&events).map_err(json_error)?;
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        binding
            .publish_checked(key(binding, ns, run, before + 1, digest), digest, &bytes)
            .await?;
        let end = sql_i64_u64(snap.through, "through")?;
        sqlx::query("insert into orchestration_feed_segments(application_id,runtime_id,tenant_id,run_id,first_sequence,last_sequence,digest)
            values($1,$2,$3,$4,$5,$6,$7)")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(before+1).bind(end).bind(digest.as_slice()).execute(&mut *tx).await.map_err(sql_error)?;
        let body = serde_json::to_vec(&snap).map_err(json_error)?;
        sqlx::query("insert into orchestration_feed_snapshots(application_id,runtime_id,tenant_id,run_id,through,body,digest)
            values($1,$2,$3,$4,$5,$6,$7) on conflict(application_id,runtime_id,tenant_id,run_id)
            do update set through=excluded.through,body=excluded.body,digest=excluded.digest")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(end).bind(&body).bind(Sha256::digest(&body).to_vec()).execute(&mut *tx).await.map_err(sql_error)?;
        let deleted=sqlx::query("delete from orchestration_feed where application_id=$1 and runtime_id=$2 and tenant_id=$3
            and run_id=$4 and sequence<=$5")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(end)
            .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
        if deleted != events.len() as u64 {
            return Err(DurableError::Conflict);
        }
        self.finish_write(tx, "feed-archive", run, snap.through)
            .await?;
        Ok(deleted)
    }

    pub(in crate::postgres) async fn restore_feed(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        let head: Option<i64> = sqlx::query_scalar(
            "select last_sequence from orchestration_feed_heads
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_optional(&mut **tx)
        .await
        .map_err(sql_error)?;
        let saved = self.snapshot(tx, run).await?;
        let mut rebuilt = FeedSnapshot::default();
        let mut segments = 0;
        while rebuilt.through < saved.through {
            let batch = self
                .segment(tx, run, rebuilt.through + 1, saved.through)
                .await?;
            let n=sqlx::query("insert into orchestration_feed(application_id,runtime_id,tenant_id,run_id,sequence,event_id,body)
                select $1,$2,$3,$4,(e->>'sequence')::bigint,(e->>'event_id')::uuid,e from jsonb_array_elements($5) e")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
                .bind(serde_json::to_value(&batch).map_err(json_error)?).execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
            if n != batch.len() as u64 {
                return Err(DurableError::Conflict);
            }
            for e in batch {
                rebuilt.extend(e)?;
            }
            segments += 1;
        }
        let valid: bool = sqlx::query_scalar(
            "select count(*)=$5 and coalesce(max(sequence),0)=$5 from orchestration_feed
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .bind(head.unwrap_or(0))
        .fetch_one(&mut **tx)
        .await
        .map_err(sql_error)?;
        if !valid || rebuilt != saved {
            return Err(DurableError::Conflict);
        }
        let n=sqlx::query("delete from orchestration_feed_segments where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
        if n != segments {
            return Err(DurableError::Conflict);
        }
        let n=sqlx::query("delete from orchestration_feed_snapshots where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
        if n != u64::from(segments > 0) {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}
