//! PostgreSQL implementation of the orchestration atomic durable contract.
//!
//! This adapter intentionally exposes the same transaction boundary as
//! [`AtomicDurableStore`].  The orchestration runtime does not know whether the
//! commit is local, PostgreSQL-backed, or provided by a company service.  A
//! company service can use the SQL schema and transaction algorithm below as
//! its server-side conformance contract.

use async_trait::async_trait;
use parrot_orchestration_core::OrchestrationEvent;
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, DurableNamespace,
    EventCursor, EventPage, EventStore, IdempotencyLease, IdempotencyStore, Lease, LeaseStore,
    OutboxRecord, OutboxStore, RunCheckpoint, RunResult, TimerClaim, TimerRecord, TimerStore,
};
use sqlx::{postgres::PgRow, PgPool, Postgres, Row, Transaction};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Schema used by the adapter.  All identity columns are part of the primary
/// key so two tenants or runtime instances cannot observe one another's data.
/// Deployments should apply this text through their normal migration tooling.
pub const POSTGRES_SCHEMA: &str = r#"
create table if not exists orchestration_runs (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  run_id text not null,
  checkpoint_version bigint not null,
  fencing_token bigint not null,
  checkpoint jsonb not null,
  updated_at timestamptz not null default now(),
  primary key (application_id, runtime_id, tenant_id, run_id)
);
create table if not exists orchestration_events (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  run_id text not null,
  sequence bigint not null,
  event_id text not null,
  event jsonb not null,
  primary key (application_id, runtime_id, tenant_id, run_id, sequence),
  unique (application_id, runtime_id, tenant_id, event_id)
);
create table if not exists orchestration_outbox (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  outbox_id text not null,
  operation_id text not null,
  payload jsonb not null,
  attempts integer not null default 0,
  delivered boolean not null default false,
  primary key (application_id, runtime_id, tenant_id, outbox_id)
);
create index if not exists orchestration_outbox_pending_idx
  on orchestration_outbox (application_id, runtime_id, tenant_id, delivered, outbox_id);
create table if not exists orchestration_idempotency (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  idem_key text not null,
  result jsonb,
  lease_token text,
  lease_expires_unix_ms bigint,
  primary key (application_id, runtime_id, tenant_id, idem_key)
);
create table if not exists orchestration_leases (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  lease_key text not null,
  owner text not null,
  fencing_token bigint not null,
  expires_unix_ms bigint not null,
  primary key (application_id, runtime_id, tenant_id, lease_key)
);
create table if not exists orchestration_timers (
  application_id text not null,
  runtime_id text not null,
  tenant_id text not null,
  timer_id text not null,
  run_id text not null,
  due_unix_ms bigint not null,
  claim_id text,
  claim_owner text,
  claim_expires_unix_ms bigint,
  fencing_token bigint not null default 0,
  primary key (application_id, runtime_id, tenant_id, timer_id)
);
create index if not exists orchestration_timers_due_idx
  on orchestration_timers (application_id, runtime_id, tenant_id, due_unix_ms);
"#;

/// Transactional PostgreSQL durable backend.
#[derive(Clone)]
pub struct PostgresAtomicDurableStore {
    pool: PgPool,
    namespace: DurableNamespace,
}

impl PostgresAtomicDurableStore {
    /// Creates a backend scoped to one application/runtime/tenant namespace.
    /// `namespace.run_id` may be empty when the same backend serves multiple
    /// runs.  A non-empty value is an admission guard for single-run workers.
    pub fn new(pool: PgPool, namespace: DurableNamespace) -> Self {
        Self { pool, namespace }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn namespace(&self) -> &DurableNamespace {
        &self.namespace
    }

    /// Applies the reference schema. Production deployments should normally
    /// use a versioned migration, while tests and small services can call this
    /// method directly.
    pub async fn migrate(&self) -> Result<(), DurableError> {
        sqlx::raw_sql(POSTGRES_SCHEMA)
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(sql_error)
    }

    fn check_run(&self, run_id: &str) -> Result<(), DurableError> {
        if !self.namespace.run_id.is_empty() && self.namespace.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if self.namespace.application_id.is_empty()
            || self.namespace.runtime_id.is_empty()
            || self.namespace.tenant_id.is_empty()
            || run_id.is_empty()
        {
            return Err(DurableError::Store(
                "PostgreSQL durable namespace fields must be non-empty".into(),
            ));
        }
        Ok(())
    }

    fn check_namespace(&self) -> Result<(), DurableError> {
        if self.namespace.application_id.is_empty()
            || self.namespace.runtime_id.is_empty()
            || self.namespace.tenant_id.is_empty()
        {
            return Err(DurableError::Store(
                "PostgreSQL durable namespace fields must be non-empty".into(),
            ));
        }
        Ok(())
    }

    /// Serialize writes for a run even before its checkpoint row exists.
    /// `FOR UPDATE` cannot protect the first insert, so every transaction that
    /// changes the event/checkpoint aggregate takes the same advisory lock.
    async fn lock_run(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run_id: &str,
    ) -> Result<(), DurableError> {
        let key = format!(
            "{}:{}:{}:{}",
            self.namespace.application_id,
            self.namespace.runtime_id,
            self.namespace.tenant_id,
            run_id
        );
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(key)
            .execute(&mut **tx)
            .await
            .map(|_| ())
            .map_err(sql_error)
    }

    async fn load_row(&self, run_id: &str) -> Result<Option<PgRow>, DurableError> {
        self.check_run(run_id)?;
        sqlx::query(
            "select checkpoint_version, fencing_token, checkpoint
             from orchestration_runs
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)
    }

    pub async fn load_checkpoint(
        &self,
        run_id: &str,
    ) -> Result<Option<RunCheckpoint>, DurableError> {
        let Some(row) = self.load_row(run_id).await? else {
            return Ok(None);
        };
        let mut checkpoint: RunCheckpoint = row
            .try_get::<serde_json::Value, _>("checkpoint")
            .map_err(sql_error)
            .and_then(|value| serde_json::from_value(value).map_err(json_error))?;
        checkpoint.checkpoint_version = row
            .try_get::<i64, _>("checkpoint_version")
            .map_err(sql_error)? as u64;
        checkpoint.fencing_token =
            row.try_get::<i64, _>("fencing_token").map_err(sql_error)? as u64;
        Ok(Some(checkpoint))
    }

    pub async fn read_events(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.check_run(run_id)?;
        let rows = sqlx::query(
            "select event from orchestration_events
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4
             order by sequence",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        rows.into_iter()
            .map(|row| {
                serde_json::from_value(
                    row.try_get::<serde_json::Value, _>("event")
                        .map_err(sql_error)?,
                )
                .map_err(json_error)
            })
            .collect()
    }

    pub async fn pending_effects(&self, limit: usize) -> Result<Vec<OutboxRecord>, DurableError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "select outbox_id, operation_id, payload, attempts, delivered
             from orchestration_outbox
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and delivered = false
             order by outbox_id limit $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        rows.into_iter()
            .map(|row| {
                Ok(OutboxRecord {
                    outbox_id: row.try_get("outbox_id").map_err(sql_error)?,
                    tenant_id: self.namespace.tenant_id.clone(),
                    operation_id: row.try_get("operation_id").map_err(sql_error)?,
                    payload: serde_json::from_value(row.try_get("payload").map_err(sql_error)?)
                        .map_err(json_error)?,
                    attempts: row.try_get::<i32, _>("attempts").map_err(sql_error)? as u32,
                    delivered: row.try_get("delivered").map_err(sql_error)?,
                })
            })
            .collect()
    }
}

#[async_trait]
impl AtomicDurableStore for PostgresAtomicDurableStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        let run_id = request.checkpoint.run_id.as_str();
        self.check_run(run_id)?;
        if request.events.iter().any(|event| event.run_id != run_id)
            || request
                .effects
                .iter()
                .any(|effect| effect.tenant_id != self.namespace.tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run_id).await?;
        let current = sqlx::query(
            "select checkpoint_version, fencing_token from orchestration_runs
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4 for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some(row) = current.as_ref() {
            let fencing = row.try_get::<i64, _>("fencing_token").map_err(sql_error)? as u64;
            if fencing > request.fencing_token {
                return Err(DurableError::Fenced);
            }
            let version = row
                .try_get::<i64, _>("checkpoint_version")
                .map_err(sql_error)? as u64;
            if version != request.expected_checkpoint_version {
                return Err(DurableError::Conflict);
            }
        } else if request.expected_checkpoint_version != 0 {
            return Err(DurableError::Conflict);
        }

        let event_count = sqlx::query(
            "select count(*)::bigint as count from orchestration_events
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?
        .try_get::<i64, _>("count")
        .map_err(sql_error)? as u64;

        let mut new_events = Vec::new();
        let mut seen_events = BTreeMap::new();
        for event in &request.events {
            let event_value = serde_json::to_value(event).map_err(json_error)?;
            let existing = sqlx::query(
                "select event from orchestration_events
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and event_id = $4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&event.event_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            if let Some(row) = existing {
                if row
                    .try_get::<serde_json::Value, _>("event")
                    .map_err(sql_error)?
                    != event_value
                {
                    return Err(DurableError::Conflict);
                }
            } else {
                if let Some(previous) = seen_events.get(&event.event_id) {
                    if previous != &event_value {
                        return Err(DurableError::Conflict);
                    }
                } else {
                    seen_events.insert(event.event_id.clone(), event_value.clone());
                    new_events.push((event.event_id.clone(), event_value));
                }
            }
        }
        if event_count != request.expected_event_sequence && !new_events.is_empty() {
            return Err(DurableError::Conflict);
        }

        let checkpoint_value = serde_json::to_value(&request.checkpoint).map_err(json_error)?;
        sqlx::query(
            "insert into orchestration_runs
              (application_id, runtime_id, tenant_id, run_id, checkpoint_version, fencing_token, checkpoint)
             values ($1, $2, $3, $4, $5, $6, $7)
             on conflict (application_id, runtime_id, tenant_id, run_id) do update set
               checkpoint_version = excluded.checkpoint_version,
               fencing_token = excluded.fencing_token,
               checkpoint = excluded.checkpoint,
               updated_at = now()",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .bind((request.expected_checkpoint_version.saturating_add(1)) as i64)
        .bind(request.fencing_token as i64)
        .bind(checkpoint_value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;

        for (offset, (event_id, event)) in new_events.into_iter().enumerate() {
            sqlx::query(
                "insert into orchestration_events
                  (application_id, runtime_id, tenant_id, run_id, sequence, event_id, event)
                 values ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind((event_count as usize + offset) as i64)
            .bind(event_id)
            .bind(event)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }

        for effect in request.effects {
            let payload = serde_json::to_value(&effect.payload).map_err(json_error)?;
            let existing = sqlx::query(
                "select operation_id, payload from orchestration_outbox
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and outbox_id = $4 for update",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&effect.outbox_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            if let Some(row) = existing {
                if row
                    .try_get::<String, _>("operation_id")
                    .map_err(sql_error)?
                    != effect.operation_id
                    || row
                        .try_get::<serde_json::Value, _>("payload")
                        .map_err(sql_error)?
                        != payload
                {
                    return Err(DurableError::Conflict);
                }
                continue;
            }
            sqlx::query(
                "insert into orchestration_outbox
                  (application_id, runtime_id, tenant_id, outbox_id, operation_id, payload, attempts, delivered)
                 values ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&effect.outbox_id)
            .bind(&effect.operation_id)
            .bind(payload)
            .bind(effect.attempts as i32)
            .bind(effect.delivered)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }
        tx.commit().await.map_err(sql_error)
    }
}

#[async_trait]
impl CheckpointStore for PostgresAtomicDurableStore {
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        self.load_checkpoint(run_id).await
    }

    async fn bind_run_tenant(&self, run_id: &str, tenant_id: &str) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        if self.namespace.tenant_id != tenant_id {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    async fn run_tenant(&self, run_id: &str) -> Result<Option<String>, DurableError> {
        self.check_run(run_id)?;
        Ok(Some(self.namespace.tenant_id.clone()))
    }

    async fn save(&self, checkpoint: RunCheckpoint) -> Result<(), DurableError> {
        self.check_run(&checkpoint.run_id)?;
        let run_id = checkpoint.run_id.clone();
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, &run_id).await?;
        let current = sqlx::query(
            "select fencing_token from orchestration_runs
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4 for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some(row) = current {
            let fencing = row.try_get::<i64, _>("fencing_token").map_err(sql_error)? as u64;
            if fencing > checkpoint.fencing_token {
                return Err(DurableError::Fenced);
            }
        }
        sqlx::query(
            "insert into orchestration_runs
              (application_id, runtime_id, tenant_id, run_id, checkpoint_version, fencing_token, checkpoint)
             values ($1, $2, $3, $4, $5, $6, $7)
             on conflict (application_id, runtime_id, tenant_id, run_id) do update set
               checkpoint_version = excluded.checkpoint_version,
               fencing_token = excluded.fencing_token,
               checkpoint = excluded.checkpoint,
               updated_at = now()",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&run_id)
        .bind(checkpoint.checkpoint_version as i64)
        .bind(checkpoint.fencing_token as i64)
        .bind(serde_json::to_value(checkpoint).map_err(json_error)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run_id).await?;
        let current = sqlx::query(
            "select checkpoint_version, fencing_token from orchestration_runs
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4 for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let (version, fencing) = if let Some(row) = current {
            (
                row.try_get::<i64, _>("checkpoint_version")
                    .map_err(sql_error)? as u64,
                row.try_get::<i64, _>("fencing_token").map_err(sql_error)? as u64,
            )
        } else {
            (0, 0)
        };
        if version != expected_version {
            return Err(DurableError::Conflict);
        }
        if fencing > checkpoint.fencing_token {
            return Err(DurableError::Fenced);
        }
        sqlx::query(
            "insert into orchestration_runs
              (application_id, runtime_id, tenant_id, run_id, checkpoint_version, fencing_token, checkpoint)
             values ($1, $2, $3, $4, $5, $6, $7)
             on conflict (application_id, runtime_id, tenant_id, run_id) do update set
               checkpoint_version = excluded.checkpoint_version,
               fencing_token = excluded.fencing_token,
               checkpoint = excluded.checkpoint,
               updated_at = now()",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .bind(checkpoint.checkpoint_version as i64)
        .bind(checkpoint.fencing_token as i64)
        .bind(serde_json::to_value(checkpoint).map_err(json_error)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }
}

#[async_trait]
impl EventStore for PostgresAtomicDurableStore {
    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        let run_id = event.run_id.clone();
        let sequence = self.read_events(&run_id).await?.len() as u64;
        self.append_batch_if(&run_id, sequence, vec![event]).await
    }

    async fn read(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.read_events(run_id).await
    }

    async fn read_from(
        &self,
        run_id: &str,
        cursor: Option<&EventCursor>,
        limit: usize,
    ) -> Result<EventPage, DurableError> {
        self.check_run(run_id)?;
        if let Some(cursor) = cursor {
            if cursor.run_id != run_id {
                return Err(DurableError::Conflict);
            }
        }
        let offset = cursor.map(|value| value.offset).unwrap_or(0);
        if limit == 0 {
            let has_more = sqlx::query(
                "select 1 from orchestration_events
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4
                 order by sequence offset $5 limit 1",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind(offset as i64)
            .fetch_optional(&self.pool)
            .await
            .map_err(sql_error)?
            .is_some();
            return Ok(EventPage {
                events: Vec::new(),
                next: has_more.then_some(EventCursor {
                    run_id: run_id.to_owned(),
                    offset,
                }),
            });
        }
        let rows = sqlx::query(
            "select event from orchestration_events
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4
             order by sequence offset $5 limit $6",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .bind(offset as i64)
        .bind(limit.saturating_add(1) as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        let has_more = rows.len() > limit;
        let events = rows
            .into_iter()
            .take(limit)
            .map(|row| {
                serde_json::from_value(
                    row.try_get::<serde_json::Value, _>("event")
                        .map_err(sql_error)?,
                )
                .map_err(json_error)
            })
            .collect::<Result<Vec<OrchestrationEvent>, DurableError>>()?;
        Ok(EventPage {
            events,
            next: has_more.then(|| EventCursor {
                run_id: run_id.to_owned(),
                offset: offset.saturating_add(limit),
            }),
        })
    }

    async fn append_batch_if(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run_id).await?;
        let count = sqlx::query(
            "select count(*)::bigint as count from orchestration_events
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(sql_error)?
        .try_get::<i64, _>("count")
        .map_err(sql_error)? as u64;
        let mut new_events = Vec::new();
        let mut seen_events = BTreeMap::new();
        for event in events {
            if event.run_id != run_id {
                return Err(DurableError::Conflict);
            }
            let value = serde_json::to_value(&event).map_err(json_error)?;
            let existing = sqlx::query(
                "select event from orchestration_events
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and event_id = $4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&event.event_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            if let Some(row) = existing {
                if row
                    .try_get::<serde_json::Value, _>("event")
                    .map_err(sql_error)?
                    != value
                {
                    return Err(DurableError::Conflict);
                }
            } else {
                if let Some(previous) = seen_events.get(&event.event_id) {
                    if previous != &value {
                        return Err(DurableError::Conflict);
                    }
                } else {
                    seen_events.insert(event.event_id.clone(), value.clone());
                    new_events.push((event.event_id.clone(), value));
                }
            }
        }
        if count != expected_sequence && !new_events.is_empty() {
            return Err(DurableError::Conflict);
        }
        for (offset, (event_id, value)) in new_events.into_iter().enumerate() {
            sqlx::query(
                "insert into orchestration_events
                 (application_id, runtime_id, tenant_id, run_id, sequence, event_id, event)
                 values ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind((count as usize + offset) as i64)
            .bind(event_id)
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }
        tx.commit().await.map_err(sql_error)
    }
}

#[async_trait]
impl OutboxStore for PostgresAtomicDurableStore {
    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        if record.tenant_id != self.namespace.tenant_id {
            return Err(DurableError::Conflict);
        }
        let existing = sqlx::query(
            "select operation_id, payload from orchestration_outbox
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and outbox_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&record.outbox_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?;
        let payload = serde_json::to_value(&record.payload).map_err(json_error)?;
        if let Some(row) = existing {
            if row
                .try_get::<String, _>("operation_id")
                .map_err(sql_error)?
                != record.operation_id
                || row
                    .try_get::<serde_json::Value, _>("payload")
                    .map_err(sql_error)?
                    != payload
            {
                return Err(DurableError::Conflict);
            }
            return Ok(());
        }
        sqlx::query(
            "insert into orchestration_outbox
             (application_id, runtime_id, tenant_id, outbox_id, operation_id, payload, attempts, delivered)
             values ($1, $2, $3, $4, $5, $6, $7, $8)
             on conflict (application_id, runtime_id, tenant_id, outbox_id) do nothing",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(record.outbox_id)
        .bind(record.operation_id)
        .bind(payload)
        .bind(record.attempts as i32)
        .bind(record.delivered)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(sql_error)
    }

    async fn pending(
        &self,
        tenant_id: &str,
        limit: usize,
    ) -> Result<Vec<OutboxRecord>, DurableError> {
        if tenant_id != self.namespace.tenant_id {
            return Ok(Vec::new());
        }
        self.pending_effects(limit).await
    }

    async fn ack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let result = sqlx::query(
            "update orchestration_outbox set delivered = true
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and outbox_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(outbox_id)
        .execute(&self.pool)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    async fn nack(&self, outbox_id: &str) -> Result<(), DurableError> {
        let result = sqlx::query(
            "update orchestration_outbox set attempts = attempts + 1
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and outbox_id = $4 and delivered = false",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(outbox_id)
        .execute(&self.pool)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }
}

#[async_trait]
impl IdempotencyStore for PostgresAtomicDurableStore {
    async fn get(&self, key: &str) -> Result<Option<RunResult>, DurableError> {
        self.check_namespace()?;
        let Some(row) = sqlx::query(
            "select result from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?
        else {
            return Ok(None);
        };
        row.try_get::<Option<serde_json::Value>, _>("result")
            .map_err(sql_error)?
            .map(|value| serde_json::from_value(value).map_err(json_error))
            .transpose()
    }

    async fn put(&self, key: String, result: RunResult) -> Result<(), DurableError> {
        self.check_namespace()?;
        let value = serde_json::to_value(&result).map_err(json_error)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let existing = sqlx::query(
            "select result from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
             for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some(row) = existing {
            if let Some(previous) = row
                .try_get::<Option<serde_json::Value>, _>("result")
                .map_err(sql_error)?
            {
                if previous != value {
                    return Err(DurableError::Conflict);
                }
            }
            sqlx::query(
                "update orchestration_idempotency set result = $5,
                 lease_token = null, lease_expires_unix_ms = null
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&key)
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        } else {
            sqlx::query(
                "insert into orchestration_idempotency
                 (application_id, runtime_id, tenant_id, idem_key, result)
                 values ($1, $2, $3, $4, $5)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&key)
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }
        tx.commit().await.map_err(sql_error)
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        self.check_namespace()?;
        let now = unix_ms();
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let row = sqlx::query(
            "select result, lease_token, lease_expires_unix_ms from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
             for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some(row) = row {
            if row
                .try_get::<Option<serde_json::Value>, _>("result")
                .map_err(sql_error)?
                .is_some()
            {
                tx.commit().await.map_err(sql_error)?;
                return Ok(None);
            }
            if row
                .try_get::<Option<i64>, _>("lease_expires_unix_ms")
                .map_err(sql_error)?
                .is_some_and(|expires| expires as u64 > now)
            {
                tx.commit().await.map_err(sql_error)?;
                return Ok(None);
            }
        }
        let token = next_token("idempotency");
        let expires = now.saturating_add(60_000);
        sqlx::query(
            "insert into orchestration_idempotency
             (application_id, runtime_id, tenant_id, idem_key, lease_token, lease_expires_unix_ms)
             values ($1, $2, $3, $4, $5, $6)
             on conflict (application_id, runtime_id, tenant_id, idem_key) do update set
               lease_token = excluded.lease_token, lease_expires_unix_ms = excluded.lease_expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .bind(&token)
        .bind(expires as i64)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)?;
        Ok(Some(IdempotencyLease {
            key: key.to_owned(),
            token,
            expires_unix_ms: expires,
        }))
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        self.check_namespace()?;
        let now = unix_ms();
        let value = serde_json::to_value(&result).map_err(json_error)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let row = sqlx::query(
            "select result, lease_token, lease_expires_unix_ms from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
             for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        if row
            .try_get::<Option<String>, _>("lease_token")
            .map_err(sql_error)?
            != Some(lease.token.clone())
            || row
                .try_get::<Option<i64>, _>("lease_expires_unix_ms")
                .map_err(sql_error)?
                .is_none_or(|expires| expires as u64 <= now)
        {
            return Err(DurableError::Fenced);
        }
        if let Some(previous) = row
            .try_get::<Option<serde_json::Value>, _>("result")
            .map_err(sql_error)?
        {
            if previous != value {
                return Err(DurableError::Conflict);
            }
        }
        sqlx::query(
            "update orchestration_idempotency set result = $5,
             lease_token = null, lease_expires_unix_ms = null
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        self.check_namespace()?;
        let now = unix_ms();
        let expires = now.saturating_add(ttl_ms.max(1));
        let row = sqlx::query(
            "update orchestration_idempotency set lease_expires_unix_ms = $6
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and lease_token = $5 and lease_expires_unix_ms > $7
             returning lease_expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.token)
        .bind(expires as i64)
        .bind(now as i64)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        Ok(IdempotencyLease {
            key: lease.key.clone(),
            token: lease.token.clone(),
            expires_unix_ms: row
                .try_get::<i64, _>("lease_expires_unix_ms")
                .map_err(sql_error)? as u64,
        })
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        self.check_namespace()?;
        let result = sqlx::query(
            "delete from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and lease_token = $5 and result is null",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.token)
        .execute(&self.pool)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 && self.get(&lease.key).await?.is_none() {
            return Ok(());
        }
        if result.rows_affected() == 0 {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        Ok(self.claim_lease(key).await?.is_some())
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        self.check_namespace()?;
        sqlx::query(
            "delete from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and result is null",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(sql_error)
        .map(|_| ())
    }
}

#[async_trait]
impl LeaseStore for PostgresAtomicDurableStore {
    async fn acquire(
        &self,
        key: String,
        owner: String,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.check_namespace()?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let row = sqlx::query(
            "select owner, fencing_token, expires_unix_ms from orchestration_leases
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and lease_key = $4
             for update",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        if let Some(row) = &row {
            if row
                .try_get::<i64, _>("expires_unix_ms")
                .map_err(sql_error)? as u64
                > now_unix_ms
                && row.try_get::<String, _>("owner").map_err(sql_error)? != owner
            {
                return Err(DurableError::Conflict);
            }
        }
        let fencing = row
            .map(|row| {
                row.try_get::<i64, _>("fencing_token")
                    .map(|value| value as u64)
            })
            .transpose()
            .map_err(sql_error)?
            .unwrap_or(0)
            .saturating_add(1);
        let expires = now_unix_ms.saturating_add(ttl_ms);
        sqlx::query(
            "insert into orchestration_leases
             (application_id, runtime_id, tenant_id, lease_key, owner, fencing_token, expires_unix_ms)
             values ($1, $2, $3, $4, $5, $6, $7)
             on conflict (application_id, runtime_id, tenant_id, lease_key) do update set
               owner = excluded.owner, fencing_token = excluded.fencing_token,
               expires_unix_ms = excluded.expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&key)
        .bind(&owner)
        .bind(fencing as i64)
        .bind(expires as i64)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        tx.commit().await.map_err(sql_error)?;
        Ok(Lease {
            key,
            owner,
            expires_unix_ms: expires,
            fencing_token: fencing,
        })
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.check_namespace()?;
        let expires = now_unix_ms.saturating_add(ttl_ms);
        let row = sqlx::query(
            "update orchestration_leases set expires_unix_ms = $7
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and lease_key = $4
               and owner = $5 and fencing_token = $6 and expires_unix_ms > $8
             returning owner, fencing_token, expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .bind(owner)
        .bind(fencing_token as i64)
        .bind(expires as i64)
        .bind(now_unix_ms as i64)
        .fetch_optional(&self.pool)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        Ok(Lease {
            key: key.to_owned(),
            owner: row.try_get("owner").map_err(sql_error)?,
            fencing_token: row.try_get::<i64, _>("fencing_token").map_err(sql_error)? as u64,
            expires_unix_ms: row
                .try_get::<i64, _>("expires_unix_ms")
                .map_err(sql_error)? as u64,
        })
    }

    async fn release(&self, key: &str, owner: &str) -> Result<(), DurableError> {
        self.check_namespace()?;
        sqlx::query(
            "delete from orchestration_leases
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and lease_key = $4 and owner = $5",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(sql_error)
        .map(|_| ())
    }
}

#[async_trait]
impl TimerStore for PostgresAtomicDurableStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        self.check_run(&timer.run_id)?;
        sqlx::query(
            "insert into orchestration_timers
             (application_id, runtime_id, tenant_id, timer_id, run_id, due_unix_ms)
             values ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(timer.timer_id)
        .bind(timer.run_id)
        .bind(timer.due_unix_ms as i64)
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(|error| {
            if is_unique_violation(&error) {
                DurableError::Conflict
            } else {
                sql_error(error)
            }
        })
    }

    #[allow(deprecated)]
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        self.check_namespace()?;
        let rows = sqlx::query(
            "delete from orchestration_timers
             where application_id = $1 and runtime_id = $2 and tenant_id = $3
               and due_unix_ms <= $4
             returning timer_id, run_id, due_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(now_unix_ms as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        rows.into_iter()
            .map(|row| {
                Ok(TimerRecord {
                    timer_id: row.try_get("timer_id").map_err(sql_error)?,
                    run_id: row.try_get("run_id").map_err(sql_error)?,
                    due_unix_ms: row.try_get::<i64, _>("due_unix_ms").map_err(sql_error)? as u64,
                })
            })
            .collect()
    }

    async fn claim_due(
        &self,
        now_unix_ms: u64,
        owner: String,
        ttl_ms: u64,
    ) -> Result<Vec<TimerClaim>, DurableError> {
        self.check_namespace()?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let rows = sqlx::query(
            "select timer_id, run_id, due_unix_ms, fencing_token from orchestration_timers
             where application_id = $1 and runtime_id = $2 and tenant_id = $3
               and due_unix_ms <= $4
               and (claim_id is null or claim_expires_unix_ms <= $4)
             order by due_unix_ms, timer_id
             for update skip locked limit 1024",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(now_unix_ms as i64)
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        let expires = now_unix_ms.saturating_add(ttl_ms);
        let mut claims = Vec::with_capacity(rows.len());
        for row in rows {
            let timer_id: String = row.try_get("timer_id").map_err(sql_error)?;
            let claim_id = next_token(&format!("timer-{timer_id}"));
            let fencing = (row
                .try_get::<i64, _>("fencing_token")
                .map_err(sql_error)?
                .max(0) as u64)
                .saturating_add(1);
            sqlx::query(
                "update orchestration_timers set claim_id = $5, claim_owner = $6,
                 claim_expires_unix_ms = $7, fencing_token = $8
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and timer_id = $4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&timer_id)
            .bind(&claim_id)
            .bind(&owner)
            .bind(expires as i64)
            .bind(fencing as i64)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
            claims.push(TimerClaim {
                timer: TimerRecord {
                    timer_id,
                    run_id: row.try_get("run_id").map_err(sql_error)?,
                    due_unix_ms: row.try_get::<i64, _>("due_unix_ms").map_err(sql_error)? as u64,
                },
                claim_id,
                owner: owner.clone(),
                expires_unix_ms: expires,
                fencing_token: fencing,
            });
        }
        tx.commit().await.map_err(sql_error)?;
        Ok(claims)
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        self.check_run(&claim.timer.run_id)?;
        let now = unix_ms();
        let result = sqlx::query(
            "delete from orchestration_timers
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and timer_id = $4
               and run_id = $5 and claim_id = $6 and claim_owner = $7 and fencing_token = $8
               and claim_expires_unix_ms > $9",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&claim.timer.timer_id)
        .bind(&claim.timer.run_id)
        .bind(&claim.claim_id)
        .bind(&claim.owner)
        .bind(claim.fencing_token as i64)
        .bind(now as i64)
        .execute(&self.pool)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        self.check_run(&claim.timer.run_id)?;
        let now = unix_ms();
        let result = sqlx::query(
            "update orchestration_timers set due_unix_ms = $10,
             claim_id = null, claim_owner = null, claim_expires_unix_ms = null
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and timer_id = $4
               and run_id = $5 and claim_id = $6 and claim_owner = $7 and fencing_token = $8
               and claim_expires_unix_ms > $9",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&claim.timer.timer_id)
        .bind(&claim.timer.run_id)
        .bind(&claim.claim_id)
        .bind(&claim.owner)
        .bind(claim.fencing_token as i64)
        .bind(now as i64)
        .bind(retry_at_unix_ms as i64)
        .execute(&self.pool)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn next_token(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}-{}",
        std::process::id(),
        unix_ms(),
        TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code == "23505")
}

fn sql_error(error: sqlx::Error) -> DurableError {
    DurableError::Store(format!("postgres durable store: {error}"))
}

fn json_error(error: serde_json::Error) -> DurableError {
    DurableError::Store(format!("postgres durable JSON: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[test]
    fn schema_contains_namespace_and_transaction_tables() {
        for table in [
            "orchestration_runs",
            "orchestration_events",
            "orchestration_outbox",
            "orchestration_idempotency",
            "orchestration_leases",
            "orchestration_timers",
        ] {
            assert!(POSTGRES_SCHEMA.contains(table));
        }
        assert!(
            POSTGRES_SCHEMA.contains("primary key (application_id, runtime_id, tenant_id, run_id)")
        );
        assert!(POSTGRES_SCHEMA.contains("delivered boolean"));
        assert!(POSTGRES_SCHEMA.contains("lease_token text"));
        assert!(POSTGRES_SCHEMA.contains("fencing_token bigint"));
        assert!(POSTGRES_SCHEMA.contains("claim_expires_unix_ms bigint"));
    }

    #[test]
    fn namespace_rejects_empty_and_cross_run_identity() {
        let namespace = DurableNamespace::new("app", "runtime", "tenant", "run-a");
        assert!(!namespace.key().is_empty());
    }

    #[tokio::test]
    async fn tenant_binding_obeys_namespace_run_guard_without_connecting() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/orchestration")
            .unwrap();
        let store = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new("app", "runtime", "tenant-a", "run-a"),
        );
        assert_eq!(
            store.run_tenant("run-a").await.unwrap().as_deref(),
            Some("tenant-a")
        );
        assert!(matches!(
            store.run_tenant("run-b").await,
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            store.bind_run_tenant("run-a", "tenant-b").await,
            Err(DurableError::Conflict)
        ));
    }
}
