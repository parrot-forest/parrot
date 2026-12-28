//! Compact PostgreSQL checkpoint history and immutable, checksummed event segments.
use super::*;
use serde_json::Value;
use sha2::{Digest, Sha256};

const SEGMENT_SIZE: usize = 128;
mod window;
pub(super) use window::Window;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ArchiveReport {
    pub runs: u64,
    pub segments: u64,
    pub events: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct History {
    #[serde(rename = "cursor_v1")]
    pub(super) count: usize,
    sha256: [u8; 32],
}

// JSONB stores -0.0 as 0.0. Use the same representation before and
// after the database round trip, including numbers inside nested values.
struct JsonbNumbers;
impl serde_json::ser::Formatter for JsonbNumbers {
    fn write_f64<W: std::io::Write + ?Sized>(
        &mut self,
        w: &mut W,
        value: f64,
    ) -> std::io::Result<()> {
        serde_json::ser::CompactFormatter.write_f64(w, if value == 0.0 { 0.0 } else { value })
    }
}

fn write_events(
    writer: impl std::io::Write,
    events: &[OrchestrationEvent],
) -> Result<(), DurableError> {
    let mut serializer = serde_json::Serializer::with_formatter(writer, JsonbNumbers);
    serde::Serialize::serialize(events, &mut serializer).map_err(json_error)
}

impl History {
    fn from_view(
        events: &[OrchestrationEvent],
        window: Option<&Window>,
    ) -> Result<Self, DurableError> {
        match window {
            Some(w) => w.extend(events),
            None => Self::new(events),
        }
    }
    pub(super) fn verify_view(
        &self,
        events: &[OrchestrationEvent],
        window: Option<&Window>,
    ) -> Result<(), DurableError> {
        let actual = Self::from_view(events, window)?;
        if actual.count != self.count || actual.sha256 != self.sha256 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
    pub(super) fn new(events: &[OrchestrationEvent]) -> Result<Self, DurableError> {
        let mut digest = Sha256::new();
        write_events(&mut digest, events)?;
        Ok(Self {
            count: events.len(),
            sha256: digest.finalize().into(),
        })
    }

    pub(super) fn verify(&self, events: &[OrchestrationEvent]) -> Result<(), DurableError> {
        if self.count != events.len() || Self::new(events)?.sha256 != self.sha256 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}

// The object form is deliberately incompatible with readers expecting a Vec.
// Never silently feed an empty log to a recovering runtime.
pub(super) fn header(mut raw: Value) -> Result<(RunCheckpoint, Option<History>), DurableError> {
    let reference = match raw.get_mut("events") {
        Some(value) if value.is_object() => {
            let history =
                serde_json::from_value(std::mem::replace(value, Value::Array(Vec::new())))
                    .map_err(json_error)?;
            Some(history)
        }
        _ => None,
    };
    Ok((serde_json::from_value(raw).map_err(json_error)?, reference))
}

pub(super) fn encode(
    cp: &mut RunCheckpoint,
    previous: Option<Value>,
    count: u64,
    added: &[(String, Value)],
    window: Option<&Window>,
) -> Result<Value, DurableError> {
    let offset = usize::try_from(count).map_err(|_| DurableError::Conflict)?;
    let (prefix, suffix) = cp
        .events
        .split_at_checked(offset)
        .ok_or(DurableError::Conflict)?;
    match previous {
        Some(raw) if raw.is_object() => serde_json::from_value::<History>(raw)
            .map_err(json_error)?
            .verify_view(prefix, window)?,
        Some(old) if old == serde_json::to_value(prefix).map_err(json_error)? => {}
        None if prefix.is_empty() => {}
        _ => return Err(DurableError::Conflict),
    }
    if suffix.len() != added.len() {
        return Err(DurableError::Conflict);
    }
    for (event, (id, value)) in suffix.iter().zip(added) {
        if event.event_id != *id || serde_json::to_value(event).map_err(json_error)? != *value {
            return Err(DurableError::Conflict);
        }
    }
    let history = History::from_view(&cp.events, window)?;
    let events = std::mem::take(&mut cp.events);
    let encoded = serde_json::to_value(&*cp);
    cp.events = events;
    let mut encoded = encoded.map_err(json_error)?;
    encoded["events"] = serde_json::to_value(history).map_err(json_error)?;
    Ok(encoded)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Archived {
    segment_v1: i64,
    sha256: [u8; 32],
}

impl PostgresAtomicDurableStore {
    pub(super) async fn has_archive(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run: &str,
    ) -> Result<bool, DurableError> {
        let ns = &self.namespace;
        sqlx::query_scalar(
            "select exists(select from orchestration_event_segments
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(run)
        .fetch_one(&mut **tx)
        .await
        .map_err(sql_error)
    }

    // Never call a pool-backed read while holding this transaction. A
    // supervisor can run with just one connection.
    pub(super) async fn archive_run(
        &self,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<ArchiveReport, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        self.check_run(run)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let Some(row) = self
            .lock_archive_candidate(&mut tx, config, runtime)
            .await?
        else {
            return Ok(ArchiveReport::default());
        };
        let raw = row.try_get("checkpoint").map_err(sql_error)?;
        let (cp, history) = header(raw)?;
        let history = history.ok_or(DurableError::Conflict)?;
        if cp.run_id != *run
            || cp
                .admission
                .as_ref()
                .is_none_or(|a| a.context.tenant_id != ns.tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        self.archive_locked(tx, cp, history).await
    }

    pub(super) async fn lock_archive_candidate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
    ) -> Result<Option<PgRow>, DurableError> {
        self.lock_completed_candidate(tx, config, runtime, false)
            .await
    }

    pub(super) async fn lock_completed_candidate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        config: &ProductionConfig,
        runtime: &parrot_orchestration_runtime::InlineRuntime,
        include_archived: bool,
    ) -> Result<Option<PgRow>, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        self.check_run(run)?;
        self.lock_run(tx, run).await?;
        sqlx::query(
            "select r.checkpoint, r.checkpoint_version, r.fencing_token,
               (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri,
               floor(extract(epoch from clock_timestamp()-r.updated_at)/86400)::bigint as age from orchestration_runs r
             join orchestration_production p using(application_id,runtime_id)
             join orchestration_leases l on l.application_id=r.application_id and l.runtime_id=r.runtime_id
               and l.tenant_id=r.tenant_id and l.lease_key=$5||r.run_id
             where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4
               and p.config=$6 and r.checkpoint->>'flow_id'=$7 and r.checkpoint->>'flow_version'=$8
               and extract(epoch from clock_timestamp()-r.updated_at)>=($9::bigint*86400)
               and l.expires_unix_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
               and (($10 and r.checkpoint ? 'checkpoint_v1') or (r.checkpoint @> '{\"completed\":true,\"status\":\"Completed\"}'
               and r.checkpoint->'active_nodes'='[]'::jsonb
               and r.checkpoint->'events' ? 'cursor_v1'))
               and not exists(select from orchestration_run_commands c where c.application_id=$1
                 and c.runtime_id=$2 and c.tenant_id=$3 and c.run_id=$4 and c.receipt is null)
               and not exists(select from orchestration_workflow_records w
                 left join orchestration_workflow_receipts e using(application_id,runtime_id,tenant_id,run_id,kind,object_id)
                 where w.application_id=$1 and w.runtime_id=$2 and w.tenant_id=$3 and w.run_id=$4
                    and w.kind='approval' and e.operation_id is null)
             for update of r,l")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(RUN_LEASE_PREFIX).bind(config.pinned(runtime)?)
            .bind(&runtime.flow().id).bind(runtime.flow().version.to_string()).bind(i64::from(config.event_cursor_retention_days))
            .bind(include_archived)
            .fetch_optional(&mut **tx).await.map_err(sql_error)
    }

    async fn archive_locked(
        &self,
        mut tx: Transaction<'_, Postgres>,
        cp: RunCheckpoint,
        history: History,
    ) -> Result<ArchiveReport, DurableError> {
        let ns = &self.namespace;
        let run = &ns.run_id;
        if self.has_archive(&mut tx, run).await? {
            // Another supervisor may have won between discovery and the lock.
            let complete:bool=sqlx::query_scalar("select count(*)=$5 and bool_and(event ? 'segment_v1')
                from orchestration_events where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
                .bind(sql_i64_usize(history.count,"event count")?)
                .fetch_one(&mut *tx).await.map_err(sql_error)?;
            if !complete {
                return Err(DurableError::Conflict);
            }
            let report = self.export_history(&mut tx, &history).await?;
            if report.runs > 0 {
                self.finish_write(tx, "archive", run, cp.checkpoint_version)
                    .await?;
            }
            return Ok(report);
        }
        let mut digest = Sha256::new();
        digest.update(b"[");
        let mut offset = 0;
        let mut report = ArchiveReport::default();
        loop {
            let first = sql_i64_usize(offset, "segment offset")?;
            let rows = sqlx::query(
                "select sequence,event_id,event from orchestration_events
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
                and sequence >= $5 order by sequence limit $6 for update",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(run)
            .bind(first)
            .bind(SEGMENT_SIZE as i64)
            .fetch_all(&mut *tx)
            .await
            .map_err(sql_error)?;
            if rows.is_empty() {
                break;
            }
            let mut events = Vec::with_capacity(rows.len());
            for row in rows {
                let e: OrchestrationEvent =
                    serde_json::from_value(row.try_get("event").map_err(sql_error)?)
                        .map_err(json_error)?;
                if offset >= history.count
                    || e.run_id != *run
                    || e.event_id != row.try_get::<String, _>("event_id").map_err(sql_error)?
                    || row.try_get::<i64, _>("sequence").map_err(sql_error)?
                        != sql_i64_usize(offset, "event index")?
                {
                    return Err(DurableError::Conflict);
                }
                events.push(e);
                offset += 1;
            }
            let mut body = Vec::new();
            write_events(&mut body, &events)?;
            // Hash the entire ordered JSON array independently of segment boundaries.
            if first != 0 {
                digest.update(b",");
            }
            digest.update(&body[1..body.len() - 1]);
            let pointer = Archived {
                segment_v1: first,
                sha256: Sha256::digest(&body).into(),
            };
            sqlx::query(
                "insert into orchestration_event_segments
                (application_id,runtime_id,tenant_id,run_id,start_sequence,event_count,body,digest)
                values ($1,$2,$3,$4,$5,$6,$7,$8)",
            )
            .bind(&ns.application_id)
            .bind(&ns.runtime_id)
            .bind(&ns.tenant_id)
            .bind(run)
            .bind(first)
            .bind(events.len() as i32)
            .bind(body)
            .bind(pointer.sha256.as_slice())
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
            let count=sqlx::query("update orchestration_events set event=$7 where application_id=$1
                and runtime_id=$2 and tenant_id=$3 and run_id=$4 and sequence >= $5 and sequence < $6")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
                .bind(first).bind(sql_i64_usize(offset,"segment end")?)
                .bind(serde_json::to_value(pointer).map_err(json_error)?)
                .execute(&mut *tx).await.map_err(sql_error)?.rows_affected();
            if count != events.len() as u64 {
                return Err(DurableError::Conflict);
            }
            report.segments += 1;
            report.events += count;
        }
        digest.update(b"]");
        if offset == 0 || offset != history.count || digest.finalize()[..] != history.sha256 {
            return Err(DurableError::Conflict);
        }
        self.export_history(&mut tx, &history).await?;
        self.finish_write(tx, "archive", run, cp.checkpoint_version)
            .await?;
        report.runs = 1;
        Ok(report)
    }

    // The caller holds the run and lease locks, and has excluded unresolved work.
    // Each segment is independently recoverable even if the transaction aborts
    // after a successful external write. Retrying uses the same object key.
    pub(super) async fn export_history(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        history: &History,
    ) -> Result<ArchiveReport, DurableError> {
        self.transfer_history(tx, history, false).await
    }

    pub(super) async fn transfer_history(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        history: &History,
        restore: bool,
    ) -> Result<ArchiveReport, DurableError> {
        use parrot_orchestration_core::EventKind;
        let Some(binding) = &self.archive else {
            return Ok(ArchiveReport::default());
        };
        let ns = &self.namespace;
        let run = &ns.run_id;
        let policy = &binding.policy;
        let age: i64=sqlx::query_scalar("select floor(extract(epoch from clock_timestamp()-r.updated_at)/86400)::bigint
            from orchestration_runs r join orchestration_event_retention p using(application_id,runtime_id,tenant_id)
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and p.policy=$5 and p.revision=$6 for share of p")
            .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run)
            .bind(serde_json::to_value(policy).map_err(json_error)?)
            .bind(binding.revision)
            .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let mut report = ArchiveReport::default();
        if !restore && age < i64::from(policy.event_days) {
            return Ok(report);
        }
        let mut digest = Sha256::new();
        digest.update(b"[");
        let mut offset = 0;
        let mut eligible = Vec::new();
        while offset < history.count {
            let first = sql_i64_usize(offset, "segment offset")?;
            let (size,body,hash):(i32,Vec<u8>,Vec<u8>)=sqlx::query_as(
                "select event_count,body,digest from orchestration_event_segments
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and start_sequence=$5 for update")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first)
                .fetch_optional(&mut **tx).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
            let hash: [u8; 32] = hash.try_into().map_err(|_| DurableError::Conflict)?;
            let external = body.is_empty();
            let body = if external {
                binding.read(ns, run, first, hash).await?
            } else {
                body
            };
            if Sha256::digest(&body)[..] != hash
                || body.first() != Some(&b'[')
                || body.last() != Some(&b']')
            {
                return Err(DurableError::Conflict);
            }
            let events: Vec<OrchestrationEvent> =
                serde_json::from_slice(&body).map_err(json_error)?;
            if events.len() != (history.count - offset).min(SEGMENT_SIZE)
                || size != events.len() as i32
            {
                return Err(DurableError::Conflict);
            }
            let mut days = policy.event_days;
            for event in &events {
                if event.run_id != *run {
                    return Err(DurableError::Conflict);
                }
                match event.kind {
                    EventKind::NodeUnknown => days = days.max(policy.unknown_days),
                    EventKind::DecisionEvaluated
                    | EventKind::GraphDeployed
                    | EventKind::MigrationApplied
                    | EventKind::CommandClaimed
                    | EventKind::CommandSettled => days = days.max(policy.audit_days),
                    _ => {}
                }
            }
            if first != 0 {
                digest.update(b",");
            }
            digest.update(&body[1..body.len() - 1]);
            offset += events.len();
            let pointer = Archived {
                segment_v1: first,
                sha256: hash,
            };
            let ids = events
                .iter()
                .map(|e| e.event_id.as_str())
                .collect::<Vec<_>>();
            let intact:bool=sqlx::query_scalar("select count(*)=$6 and bool_and(event=$7 and event_id=($8::text[])[(sequence-$5+1)::int])
                from orchestration_events where application_id=$1 and runtime_id=$2 and tenant_id=$3
                and run_id=$4 and sequence>=$5 and sequence<$5+$6")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first)
                .bind(i64::from(size)).bind(serde_json::to_value(pointer).map_err(json_error)?).bind(ids)
                .fetch_one(&mut **tx).await.map_err(sql_error)?;
            if !intact {
                return Err(DurableError::Conflict);
            }
            if restore && external {
                let n=sqlx::query("update orchestration_event_segments set body=$6
                    where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and start_sequence=$5 and octet_length(body)=0")
                    .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first).bind(body)
                    .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
                if n != 1 {
                    return Err(DurableError::Conflict);
                }
                report.runs = 1;
                report.segments += 1;
                report.events += size as u64;
            } else if !restore && !external && age >= i64::from(days) {
                eligible.push((first, hash, size));
            }
        }
        digest.update(b"]");
        if offset == 0 || digest.finalize()[..] != history.sha256 {
            return Err(DurableError::Conflict);
        }
        // All segments are locked. Fetch one body at a time only after the
        // entire ordered history matches the trusted checkpoint.
        for (first, hash, size) in eligible {
            let body:Vec<u8>=sqlx::query_scalar(
                "select body from orchestration_event_segments
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and start_sequence=$5")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first)
                .fetch_one(&mut **tx).await.map_err(sql_error)?;
            binding.publish(ns, first, hash, &body).await?;
            let n=sqlx::query("update orchestration_event_segments set body=''::bytea,archived_at=clock_timestamp()
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and start_sequence=$5 and digest=$6")
                .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first).bind(hash.as_slice())
                .execute(&mut **tx).await.map_err(sql_error)?.rows_affected();
            if n != 1 {
                return Err(DurableError::Conflict);
            }
            report.runs = 1;
            report.segments += 1;
            report.events += size as u64;
        }
        Ok(report)
    }

    pub(super) async fn read_history(
        &self,
        run: &str,
        end: Option<usize>,
    ) -> Result<Vec<OrchestrationEvent>, DurableError> {
        let mut events = Vec::new();
        while end.is_none_or(|n| events.len() < n) {
            let limit = end.map_or(SEGMENT_SIZE, |n| SEGMENT_SIZE.min(n - events.len()));
            let page = self
                .read_from(
                    run,
                    Some(&EventCursor {
                        run_id: run.into(),
                        offset: events.len(),
                    }),
                    limit,
                )
                .await?;
            events.extend(page.events);
            if page.next.is_none() {
                break;
            }
        }
        Ok(events)
    }

    pub(super) async fn decode_page(
        &self,
        run: &str,
        rows: impl Iterator<Item = PgRow>,
    ) -> Result<Vec<OrchestrationEvent>, DurableError> {
        let ns = &self.namespace;
        let mut segment: Option<(Archived, Vec<OrchestrationEvent>)> = None;
        let mut events = Vec::new();
        for row in rows {
            let raw: Value = row.try_get("event").map_err(sql_error)?;
            let event: OrchestrationEvent = if raw.get("segment_v1").is_some() {
                let pointer: Archived = serde_json::from_value(raw).map_err(json_error)?;
                let first = pointer.segment_v1;
                if segment.as_ref().is_none_or(|(s, _)| s.segment_v1 != first) {
                    let segment_row=sqlx::query(
                        "select event_count,body,digest,
                        (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri
                        from orchestration_event_segments
                        where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and start_sequence=$5")
                        .bind(&ns.application_id).bind(&ns.runtime_id).bind(&ns.tenant_id).bind(run).bind(first)
                        .fetch_optional(&self.pool).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
                    let size: i32 = segment_row.try_get("event_count").map_err(sql_error)?;
                    let body: Vec<u8> = segment_row.try_get("body").map_err(sql_error)?;
                    let digest: Vec<u8> = segment_row.try_get("digest").map_err(sql_error)?;
                    if digest != pointer.sha256 {
                        return Err(DurableError::Conflict);
                    }
                    let body = if body.is_empty() {
                        self.reader_binding(&segment_row)?
                            .read(ns, run, first, pointer.sha256)
                            .await?
                    } else {
                        body
                    };
                    if Sha256::digest(&body)[..] != pointer.sha256 {
                        return Err(DurableError::Conflict);
                    }
                    let values: Vec<OrchestrationEvent> =
                        serde_json::from_slice(&body).map_err(json_error)?;
                    if size <= 0 || values.len() != size as usize || values.len() > SEGMENT_SIZE {
                        return Err(DurableError::Conflict);
                    }
                    segment = Some((
                        Archived {
                            segment_v1: first,
                            sha256: pointer.sha256,
                        },
                        values,
                    ));
                }
                let (saved, values) = segment.as_ref().ok_or(DurableError::Conflict)?;
                if saved.sha256 != pointer.sha256 {
                    return Err(DurableError::Conflict);
                }
                let pos = row
                    .try_get::<i64, _>("sequence")
                    .map_err(sql_error)?
                    .checked_sub(first)
                    .and_then(|v| usize::try_from(v).ok())
                    .ok_or(DurableError::Conflict)?;
                values.get(pos).cloned().ok_or(DurableError::Conflict)?
            } else {
                serde_json::from_value(raw).map_err(json_error)?
            };
            if event.run_id != run
                || event.event_id != row.try_get::<String, _>("event_id").map_err(sql_error)?
            {
                return Err(DurableError::Conflict);
            }
            events.push(event);
        }
        Ok(events)
    }
}
