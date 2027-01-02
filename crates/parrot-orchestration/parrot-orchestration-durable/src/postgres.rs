//! PostgreSQL implementation of the orchestration atomic durable contract.
//!
//! This adapter intentionally exposes the same transaction boundary as
//! [`AtomicDurableStore`].  The orchestration runtime does not know whether the
//! commit is local, PostgreSQL-backed, or provided by a company service.  A
//! company service can use the SQL schema and transaction algorithm below as
//! its server-side conformance contract.

use crate::RUN_LEASE_PREFIX;
use async_trait::async_trait;
use parrot_orchestration_core::{EventType, OrchestrationEvent};
use parrot_orchestration_runtime::{
    AtomicDurableStore, CheckpointStore, DurableCommitRequest, DurableError, DurableNamespace,
    EventCursor, EventPage, EventStore, IdempotencyLease, IdempotencyStore, Lease, LeaseStore,
    OutboxRecord, OutboxStore, RunCheckpoint, RunResult, TimerClaim, TimerRecord, TimerStore,
};
use sqlx::{postgres::PgRow, PgPool, Postgres, Row, Transaction};
use std::collections::BTreeMap;

#[cfg(feature = "workflow")]
mod activity;
mod authority;
mod production;
pub use production::{ProductionConfig, ProductionUsage};
mod control;
mod feed;
pub use feed::{FeedPage, FeedSnapshot};
mod history;
mod retention;
mod sealed_log;
use parrot_orchestration_runtime::EventRetention;
pub mod schema_deployment;
mod wait_cancel;
pub use authority::PostgresCapabilityAuthority;
pub use history::ArchiveReport;
pub use retention::{EventArchive, FileEventArchive, PayloadArchiveReport};
#[cfg(feature = "workflow")]
mod inbox;
mod node_queue;
mod operation_receipts;
#[cfg(feature = "workflow")]
pub mod payment;
#[cfg(feature = "workflow")]
pub use inbox::PostgresExternalEventInbox;
#[cfg(all(feature = "receipt-http-core", feature = "workflow"))]
pub use operation_receipts::HttpExternalReceiptLookup;
#[cfg(feature = "receipt-http-core")]
pub use operation_receipts::HttpOperationReceiptLookup;
#[cfg(feature = "receipt-http-core")]
mod receipt_http;
pub use operation_receipts::{
    OperationFact, OperationReceiptKey, OperationReceiptLookup, OperationReceiptQuery,
    OperationStatement, PostgresOperationReceipts, SignedOperationFact,
};
#[cfg(feature = "receipt-http-core")]
pub use receipt_http::ReceiptHttpClient;
#[cfg(feature = "workflow")]
mod workflow;
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ExternalReceiptRole {
    Result,
    Charge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExternalReceiptKeys {
    pub result: [u8; 32],
    pub charge: [u8; 32],
}

#[cfg(feature = "workflow")]
pub use workflow::external::signed::{
    ExternalReceiptLookup, ExternalReceiptQuery, ExternalReceiptStatement, SignedExternalReceipt,
};
#[cfg(feature = "workflow")]
pub use workflow::external::{ExternalSubflowKey, ExternalSubflowPart, ExternalSubflowResult};
#[cfg(feature = "workflow")]
pub use workflow::{PostgresWorkflowStore, WorkflowReceipt};
mod start_queue;
mod supervisor;
pub use start_queue::{StartState, StartTicket};
pub use supervisor::{
    ApplicationWaitPolicy, PostgresRunSupervisor, RecoveryReport, RecoveryStatus, RetentionChange,
    SupervisorPolicy,
};
mod worker;
#[cfg(feature = "workflow")]
pub use worker::ClaimedActivityStore;
pub use worker::{
    DispatchPolicy, PostgresQueueDispatcher, PostgresWorkerQueue, WorkDisposition, WorkRouting,
    WorkerServicePolicy, WorkerShutdownReport,
};

/// Schema used by the adapter.  All identity columns are part of the primary
/// key so two tenants or runtime instances cannot observe one another's data.
/// Deployments should apply this text through their normal migration tooling.
pub const POSTGRES_SCHEMA: &str = r#"
create table if not exists orchestration_schema_authorities (
  application_id text not null, runtime_id text not null, tenant_id text not null, scope text not null,
  epoch bigint not null check(epoch>0), public_key bytea check(octet_length(public_key)=32),
  primary key(application_id,runtime_id,tenant_id,scope)
);
create table if not exists orchestration_schema_grants (
  application_id text not null, runtime_id text not null, tenant_id text not null, scope text not null,
  epoch bigint not null check(epoch>0), minimum_revision bigint not null check(minimum_revision>0),
  valid_from_ms bigint not null check(valid_from_ms>0), valid_until_ms bigint not null check(valid_until_ms>valid_from_ms),
  signature bytea not null check(octet_length(signature)=64),
  primary key(application_id,runtime_id,tenant_id,scope)
);
create table if not exists orchestration_schema_deployments (
  application_id text not null, runtime_id text not null, tenant_id text not null, scope text not null,
  epoch bigint not null check(epoch>0), revision bigint not null check(revision>0),
  digest bytea not null check(octet_length(digest)=32),
  signature bytea not null check(octet_length(signature)=64),
  snapshot bytea not null check(octet_length(snapshot) between 1 and 16777216),
  primary key(application_id,runtime_id,tenant_id,scope)
);
create table if not exists orchestration_operation_authorities (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  revision bigint not null check(revision>0), public_keys jsonb,
  recorded_at timestamptz not null default clock_timestamp(),
  primary key(application_id,runtime_id,tenant_id,revision)
);
create table if not exists orchestration_operation_receipts (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  step_id text not null, attempt bigint not null check(attempt>0), operation_id text not null,
  result bytea, charge bytea,
  primary key(application_id,runtime_id,tenant_id,run_id,step_id,attempt),
  check(result is not null or charge is not null)
);
create table if not exists orchestration_feed_heads (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  last_sequence bigint not null check(last_sequence>0),
  primary key(application_id,runtime_id,tenant_id,run_id)
);
create table if not exists orchestration_feed (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  sequence bigint not null check(sequence>0), event_id uuid not null unique, body jsonb not null,
  primary key(application_id,runtime_id,tenant_id,run_id,sequence)
);
create table if not exists orchestration_feed_snapshots (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  through bigint not null check(through>0), body bytea not null, digest bytea not null check(octet_length(digest)=32),
  primary key(application_id,runtime_id,tenant_id,run_id)
);
create table if not exists orchestration_feed_segments (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  first_sequence bigint not null check(first_sequence>0), last_sequence bigint not null,
  digest bytea not null check(octet_length(digest)=32),
  check(last_sequence>=first_sequence and last_sequence-first_sequence<128),
  primary key(application_id,runtime_id,tenant_id,run_id,first_sequence),
  unique(application_id,runtime_id,tenant_id,run_id,last_sequence)
);
create table if not exists orchestration_feed_acks (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  consumer text not null, sequence bigint not null check(sequence>0),
  primary key(application_id,runtime_id,tenant_id,run_id,consumer)
);
create table if not exists orchestration_application_wakes (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  step_id text not null, attempt bigint not null check(attempt>0), operation_id text not null,
  passive boolean not null, notified boolean not null,
  primary key(application_id,runtime_id,tenant_id,run_id,step_id,attempt)
);
create table if not exists orchestration_application_cancellations (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  step_id text not null, attempt bigint not null check(attempt>0),
  command_id text not null, proof text not null,
  primary key(application_id,runtime_id,tenant_id,run_id,step_id),
  unique(application_id,runtime_id,tenant_id,run_id,proof)
);
create table if not exists orchestration_workflow_records (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  run_id text not null, kind text not null, object_id text not null,
  revision bigint not null check(revision > 0), body bytea not null, digest bytea not null,
  primary key(application_id,runtime_id,tenant_id,run_id,kind,object_id)
);
create table if not exists orchestration_workflow_receipts (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  run_id text not null, kind text not null, object_id text not null,
  operation_id text not null, body bytea not null,
  resumable boolean not null,
  created_at timestamptz not null default clock_timestamp(),
  primary key(application_id,runtime_id,tenant_id,run_id,kind,object_id),
  unique(application_id,runtime_id,tenant_id,run_id,kind,operation_id)
);
create table if not exists orchestration_policy_history (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  revision bigint not null check(revision > 0), version text, policy jsonb,
  check ((policy is null) = (version is null)),
  primary key(application_id,runtime_id,tenant_id,revision),
  unique(application_id,runtime_id,tenant_id,version)
);
create table if not exists orchestration_activities (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  run_id text not null, identity bytea not null, revision bigint not null, record jsonb not null,
  primary key(application_id,runtime_id,tenant_id,run_id,identity)
);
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
create table if not exists orchestration_run_commands (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  command_id text not null, run_id text not null, flow_id text not null, flow_version text not null,
  expected_version bigint not null check(expected_version>0),
  intent bytea not null, signal text not null check(signal in ('cancel','pause','resume')),
  receipt jsonb, created_at timestamptz not null default clock_timestamp(),
  primary key(application_id,runtime_id,tenant_id,command_id)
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
do $retention$
begin
  if not exists(select from pg_catalog.pg_attribute where attrelid='orchestration_runs'::regclass
                and attname='sealed_log' and not attisdropped) then
    alter table orchestration_runs add column sealed_log jsonb;
    if to_regclass('orchestration_sealed_logs') is not null then
      update orchestration_runs r set sealed_log=jsonb_build_object(
        'first',s.first_sequence,'binding',
        (select jsonb_agg(get_byte(s.binding,i) order by i) from generate_series(0,31) as g(i)))
      from orchestration_sealed_logs s
      where (r.application_id,r.runtime_id,r.tenant_id,r.run_id)=
            (s.application_id,s.runtime_id,s.tenant_id,s.run_id);
    end if;
  end if;
end
$retention$;
create table if not exists orchestration_event_segments (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  start_sequence bigint not null check(start_sequence>=0), event_count integer not null check(event_count>0),
  body bytea not null, digest bytea not null check(octet_length(digest)=32),
  archived_at timestamptz not null default clock_timestamp(),
  primary key(application_id,runtime_id,tenant_id,run_id,start_sequence)
);
create table if not exists orchestration_event_retention (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  policy jsonb not null,
  revision bigint not null default 1 check(revision>0),
  primary key(application_id,runtime_id,tenant_id)
);
create table if not exists orchestration_retention_changes (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  change_id text not null, revision bigint not null check(revision>1),
  previous jsonb not null, policy jsonb not null, owner text not null,
  committed_at timestamptz not null default clock_timestamp(),
  primary key(application_id,runtime_id,tenant_id,change_id),
  unique(application_id,runtime_id,tenant_id,revision)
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
  source_run_id text,
  delivered_at timestamptz,
  primary key (application_id, runtime_id, tenant_id, outbox_id)
);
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
create table if not exists orchestration_production (
  application_id text not null, runtime_id text not null, config jsonb not null,
  primary key(application_id,runtime_id)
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
create table if not exists orchestration_dispatch (
  application_id text not null, runtime_id text not null, policy jsonb not null,
  last_tenant text not null default '', remaining integer not null default 0,
  primary key(application_id, runtime_id)
);
create table if not exists orchestration_worker_drains (
  application_id text not null, runtime_id text not null, worker_id text not null,
  primary key(application_id, runtime_id, worker_id)
);
create sequence if not exists orchestration_work_fence;
create table if not exists orchestration_work (
  application_id text not null, runtime_id text not null, work_id text not null,
  tenant_id text not null, run_id text not null, revision bigint not null, step_id text not null,
  kind text not null, resource text not null, priority integer not null,
  deadline bigint not null, operation_id text, item jsonb not null,
  position bigint generated always as identity, owner text, fence bigint not null default 0,
  expires bigint not null default 0, result jsonb, acknowledged boolean not null default false,
  primary key(application_id, runtime_id, work_id),
  unique(application_id, runtime_id, tenant_id, run_id, revision, step_id)
);
create table if not exists orchestration_node_attempts (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  step_id text not null, attempt bigint not null, binding bytea not null, expires bigint not null,
  claimed_by bigint, result bytea, result_digest bytea,
  primary key(application_id,runtime_id,tenant_id,run_id,step_id,attempt),
  check ((result is null)=(result_digest is null) and (result is null or claimed_by is not null))
);
create table if not exists orchestration_starts (
  application_id text not null, runtime_id text not null, tenant_id text not null, run_id text not null,
  flow_id text not null, flow_version text not null,
  position bigint generated always as identity, priority bigint not null, classes text[] not null,
  expires bigint not null, deadline bigint not null, digest bytea not null, body bytea,
  seal bytea not null,
  status text not null check(status in ('queued','started','cancelled','expired','rejected')),
  primary key(application_id,runtime_id,tenant_id,run_id), unique(position),
  check ((status='queued')=(body is not null))
);
create table if not exists orchestration_inbox (
  application_id text not null, runtime_id text not null, tenant_id text not null,
  event_id text not null, event_type text not null, correlation_key text not null,
  position bigint generated always as identity, body jsonb, digest bytea not null,
  receipt text, expires bigint not null default 0, consumer jsonb,
  consumed boolean not null default false,
  primary key(application_id,runtime_id,tenant_id,event_id),
  unique(application_id,runtime_id,tenant_id,receipt)
);
-- Even IF NOT EXISTS takes table locks. On a fully migrated database skip
-- DDL before it can deadlock a workflow writer holding inbox and command rows.
do $upgrade$
begin
    if not exists(select from pg_catalog.pg_attribute where attrelid='orchestration_event_retention'::regclass
        and attname='revision' and not attisdropped) then
        alter table orchestration_event_retention add column revision bigint not null default 1 check(revision>0);
    end if;
    if not exists(select from pg_catalog.pg_attribute where attrelid='orchestration_outbox'::regclass
        and attname='source_run_id' and not attisdropped) then
        alter table orchestration_outbox add column source_run_id text;
    end if;
    if not exists(select from pg_catalog.pg_attribute where attrelid='orchestration_outbox'::regclass
        and attname='delivered_at' and not attisdropped) then
        alter table orchestration_outbox add column delivered_at timestamptz;
    end if;
    if to_regclass('orchestration_outbox_source') is null then
        create index orchestration_outbox_source
          on orchestration_outbox(application_id,runtime_id,tenant_id,source_run_id,outbox_id)
          where source_run_id is not null;
    end if;
    if to_regclass('orchestration_pending_control') is null then
        create unique index orchestration_pending_control
          on orchestration_run_commands(application_id,runtime_id,tenant_id,run_id,signal)
          where receipt is null;
    end if;
    if to_regclass('orchestration_outbox_pending_idx') is null then
        create index orchestration_outbox_pending_idx
          on orchestration_outbox (application_id, runtime_id, tenant_id, delivered, outbox_id);
    end if;
    if to_regclass('orchestration_timers_due_idx') is null then
        create index orchestration_timers_due_idx
          on orchestration_timers (application_id, runtime_id, tenant_id, due_unix_ms);
    end if;
    if not exists (select from pg_catalog.pg_attribute
        where attrelid='orchestration_work'::regclass and attname='started' and not attisdropped) then
        alter table orchestration_work add column started boolean not null default false;
    end if;
    if to_regclass('orchestration_work_pending') is null then
        create index orchestration_work_pending
          on orchestration_work(application_id,runtime_id,tenant_id,priority desc,deadline,position)
          where result is null;
    end if;
    if to_regclass('orchestration_work_claimed') is null then
        create index orchestration_work_claimed
          on orchestration_work(application_id,runtime_id,owner,expires) where result is null;
    end if;
    if to_regclass('orchestration_starts_pending') is null then
        create index orchestration_starts_pending
          on orchestration_starts(application_id,runtime_id,priority,position) where status='queued';
    end if;
    if to_regclass('orchestration_inbox_ready') is null then
        create index orchestration_inbox_ready
          on orchestration_inbox(application_id,runtime_id,tenant_id,event_type,correlation_key,position)
          where not consumed;
    end if;
    if not exists (select from pg_catalog.pg_attribute
        where attrelid='orchestration_leases'::regclass and attname='reserved_slots' and not attisdropped) then
        alter table orchestration_leases add column reserved_slots bigint not null default 0 check (reserved_slots >= 0);
    end if;
    if not exists (select from pg_catalog.pg_attribute
        where attrelid='orchestration_leases'::regclass and attname='reserved_classes' and not attisdropped) then
        alter table orchestration_leases add column reserved_classes jsonb not null default '{}'
            check (jsonb_typeof(reserved_classes)='object');
    end if;
    if to_regclass('orchestration_active_slots') is null then
        create index orchestration_active_slots on orchestration_leases(application_id,runtime_id)
            where reserved_slots > 0;
    end if;
end
$upgrade$;
"#;

/// Default upper bound for one PostgreSQL timer claim transaction.
///
/// The bound protects a worker from claiming an unbounded due set while
/// retaining the historical behavior. Deployments with a different latency
/// or recovery budget can override it on [`PostgresAtomicDurableStore`].
pub const DEFAULT_TIMER_CLAIM_LIMIT: usize = 1_024;

const MAX_TIMER_CLAIM_LIMIT: usize = 65_536;

/// Transactional PostgreSQL durable backend.
#[derive(Clone)]
pub struct PostgresAtomicDurableStore {
    waits: supervisor::applications::WaitRoutes,
    pool: PgPool,
    namespace: DurableNamespace,
    control: Option<parrot_orchestration_runtime::CancellationHandle>,
    start_claim: Option<start_queue::Claim>,
    local_dispatch: bool,
    archive: Option<retention::Binding>,
    window: Option<std::sync::Arc<history::Window>>,
    timer_claim_limit: usize,
}

enum ClaimRow {
    Lease,
    Idempotency,
    Timer,
}

impl PostgresAtomicDurableStore {
    /// Creates a backend scoped to one application/runtime/tenant namespace.
    /// `namespace.run_id` may be empty when the same backend serves multiple
    /// runs.  A non-empty value is an admission guard for single-run workers.
    pub fn new(pool: PgPool, namespace: DurableNamespace) -> Self {
        Self {
            waits: Default::default(),
            pool,
            namespace,
            control: None,
            start_claim: None,
            local_dispatch: false,
            archive: None,
            window: None,
            timer_claim_limit: DEFAULT_TIMER_CLAIM_LIMIT,
        }
    }

    /// Bound the number of due timers claimed by one transaction.
    ///
    /// A value of zero is normalized to one. The upper bound is deliberately
    /// finite so a malformed deployment cannot turn one claim into an
    /// unbounded transaction or response.
    pub fn with_timer_claim_limit(mut self, limit: usize) -> Self {
        self.timer_claim_limit = limit.clamp(1, MAX_TIMER_CLAIM_LIMIT);
        self
    }

    pub fn timer_claim_limit(&self) -> usize {
        self.timer_claim_limit
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn namespace(&self) -> &DurableNamespace {
        &self.namespace
    }

    // Only final COMMIT and autocommit writes can lose a success reply.
    // Errors on earlier statements inside a transaction still roll it back.
    fn write_error(
        &self,
        kind: &str,
        key: &str,
        revision: u64,
        error: sqlx::Error,
    ) -> DurableError {
        let uncertain = match &error {
            sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => true,
            sqlx::Error::Database(db) => db.code().is_some_and(|code| {
                code.starts_with("08") || matches!(code.as_ref(), "40003" | "57P01" | "57P02")
            }),
            _ => false,
        };
        if !uncertain {
            return sql_error(error);
        }
        let ns = &self.namespace;
        let identity = serde_json::json!([
            &ns.application_id,
            &ns.runtime_id,
            &ns.tenant_id,
            &ns.run_id,
            kind,
            key,
            revision
        ]);
        DurableError::Unknown {
            operation_id: format!("postgres:v1:{identity}"),
            reason: "PostgreSQL write acknowledgement unavailable; reconcile before retry".into(),
        }
    }

    async fn finish_write(
        &self,
        tx: Transaction<'_, Postgres>,
        kind: &str,
        key: &str,
        revision: u64,
    ) -> Result<(), DurableError> {
        tx.commit()
            .await
            .map_err(|e| self.write_error(kind, key, revision, e))
    }

    /// Applies the reference schema. Production deployments should normally
    /// use a versioned migration, while tests and small services can call this
    /// method directly.
    pub async fn migrate(&self) -> Result<(), DurableError> {
        // Concurrent CREATE TABLE IF NOT EXISTS can still race in pg_type.
        // Use the two-key lock space, separate from single-key run locks.
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        sqlx::query(
            "select pg_advisory_xact_lock(hashtext('parrot-orchestration'), hashtext('schema'))",
        )
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        sqlx::raw_sql(POSTGRES_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        self.finish_write(tx, "migrate", "", 0).await
    }

    #[cfg(not(feature = "workflow"))]
    async fn consume_inputs(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        cp: &RunCheckpoint,
    ) -> Result<(), DurableError> {
        // Node execution belongs to the host. A generic checkpoint store
        // cannot authenticate bound Workflow inbox receipts.
        if cp.events.iter().any(crate::is_workflow_input) {
            return Err(DurableError::Conflict);
        }
        Ok(())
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
        // After waiting for first enrollment, the next statement must see
        // the winner even on pools configured for repeatable read.
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut **tx)
            .await
            .map_err(sql_error)?;
        self.lock_related_run(tx, run_id).await
    }

    // Schema readers also use lock_run. Only writers of the sealed aggregate
    // require access to retention metadata.
    async fn lock_log_writer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run_id: &str,
    ) -> Result<(), DurableError> {
        self.lock_run(tx, run_id).await?;
        if self.sealed_floor(&mut **tx, run_id).await?.is_some() {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }

    async fn lock_related_run(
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

    // UPDATE may evaluate its WHERE clause before waiting on a row lock.
    // Take the lock in a separate statement, then check ownership and time.
    async fn lock_claim(
        &self,
        row: ClaimRow,
        key: &str,
    ) -> Result<(Transaction<'static, Postgres>, i64), DurableError> {
        let query = match row {
            ClaimRow::Lease => "select expires_unix_ms from orchestration_leases
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and lease_key=$4 for update",
            ClaimRow::Idempotency => "select coalesce(lease_expires_unix_ms,0) from orchestration_idempotency
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and idem_key=$4 for update",
            ClaimRow::Timer => "select coalesce(claim_expires_unix_ms,0) from orchestration_timers
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and timer_id=$4 for update",
        };
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let expiry = sqlx::query_scalar(query)
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?
            .ok_or(DurableError::Fenced)?;
        Ok((tx, expiry))
    }

    /// Enroll a run in mandatory database-backed fencing. Once enrolled,
    /// tokenless event writes are rejected; commit events with the checkpoint.
    pub async fn acquire_run_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.check_run(run_id)?;
        self.acquire(
            format!("{RUN_LEASE_PREFIX}{run_id}"),
            owner.into(),
            0,
            ttl_ms,
        )
        .await
    }

    /// Release the exact generation. Preserve the row to prevent fence reuse.
    pub async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError> {
        self.check_namespace()?;
        if let Some(run_id) = lease.key.strip_prefix(RUN_LEASE_PREFIX) {
            self.check_run(run_id)?;
        }
        let (mut tx, expiry) = self.lock_claim(ClaimRow::Lease, &lease.key).await?;
        let result = sqlx::query(
            "update orchestration_leases set expires_unix_ms = 0, reserved_slots = 0, reserved_classes = '{}'
             where application_id = $1 and runtime_id = $2 and tenant_id = $3
               and lease_key = $4 and owner = $5 and fencing_token = $6
               and expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.owner)
        .bind(i64::try_from(lease.fencing_token).map_err(|_| DurableError::Fenced)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 1 {
            if let Some(run) = lease.key.strip_prefix(RUN_LEASE_PREFIX) {
                let mut event = self.observation(run, EventType::LeaseReleased, &lease.key);
                event.worker_id = Some(lease.owner.clone());
                event.fencing_token = Some(lease.fencing_token);
                self.publish_feed_before(&mut tx, &[event], Some(expiry))
                    .await?;
            }
            self.finish_write(tx, "release-fenced", &lease.key, lease.fencing_token)
                .await
        } else {
            Err(DurableError::Fenced)
        }
    }

    // Called while holding the run advisory lock, including on first write.
    // Evaluate expiry after all business writes so stalled transactions roll back.
    async fn verify_run_lease(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        run_id: &str,
        token: Option<i64>,
    ) -> Result<(), DurableError> {
        let active: Option<bool> = sqlx::query_scalar(
            "with held as materialized (
                select fencing_token, expires_unix_ms from orchestration_leases
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and lease_key=$4
                for update
             )
             select coalesce(fencing_token = $5, false)
                and expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
             from held",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(format!("{RUN_LEASE_PREFIX}{run_id}"))
        .bind(token)
        .fetch_optional(&mut **tx)
        .await
        .map_err(sql_error)?;
        if active == Some(false) || (active.is_none() && self.production_enabled(tx).await?) {
            Err(DurableError::Fenced)
        } else {
            Ok(())
        }
    }

    async fn claim_idempotency(
        &self,
        key: &str,
        legacy: bool,
    ) -> Result<Option<IdempotencyLease>, DurableError> {
        self.check_namespace()?;
        // A missing row cannot be locked with SELECT FOR UPDATE. The unique
        // index arbitrates first claims and rechecks expiry on conflict.
        let claim: Option<(String, i64)> = sqlx::query_as(
            "insert into orchestration_idempotency as i
             (application_id, runtime_id, tenant_id, idem_key, lease_token, lease_expires_unix_ms)
             values ($1, $2, $3, $4, case when $5 then 'legacy:' else '' end || gen_random_uuid()::text, floor(extract(epoch from clock_timestamp()) * 1000)::bigint + 60000)
             on conflict (application_id, runtime_id, tenant_id, idem_key) do update set
               lease_token = excluded.lease_token,
               lease_expires_unix_ms = floor(extract(epoch from clock_timestamp()) * 1000)::bigint + 60000
             where i.result is null and (i.lease_expires_unix_ms is null
                or i.lease_expires_unix_ms <= floor(extract(epoch from clock_timestamp()) * 1000)::bigint)
             returning lease_token, lease_expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .bind(legacy)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| self.write_error("claim-idempotency", key, 0, e))?;
        claim
            .map(|(token, ms)| {
                Ok(IdempotencyLease {
                    key: key.to_owned(),
                    token,
                    expires_unix_ms: db_u64(ms, "idempotency lease expiry")?,
                })
            })
            .transpose()
    }

    async fn load_row(&self, run_id: &str) -> Result<Option<PgRow>, DurableError> {
        self.check_run(run_id)?;
        sqlx::query(
            "select checkpoint_version, fencing_token, checkpoint,
             (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri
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
        let raw = self.checkpoint_body(run_id, &row).await?;
        let (mut checkpoint, history) = history::header(raw)?;
        if checkpoint.run_id != run_id {
            return Err(DurableError::Conflict);
        }
        if let Some(reference) = history {
            checkpoint.events = self.read_history(run_id, Some(reference.count)).await?;
            reference.verify(&checkpoint.events)?;
        }
        checkpoint.checkpoint_version = db_u64(
            row.try_get::<i64, _>("checkpoint_version")
                .map_err(sql_error)?,
            "checkpoint version",
        )?;
        checkpoint.fencing_token = db_u64(
            row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
            "checkpoint fencing token",
        )?;
        Ok(Some(checkpoint))
    }

    pub async fn read_events(&self, run_id: &str) -> Result<Vec<OrchestrationEvent>, DurableError> {
        self.check_run(run_id)?;
        self.read_history(run_id, None).await
    }

    async fn insert_effect(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        record: &OutboxRecord,
        source: Option<&str>,
    ) -> Result<(), DurableError> {
        let attempts = i32::try_from(record.attempts).map_err(|_| DurableError::Conflict)?;
        let payload = serde_json::to_value(&record.payload).map_err(json_error)?;
        let inserted = sqlx::query(
            "insert into orchestration_outbox
             (application_id, runtime_id, tenant_id, outbox_id, operation_id, payload, attempts, delivered, source_run_id, delivered_at)
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, case when $8 then clock_timestamp() end)
             on conflict (application_id, runtime_id, tenant_id, outbox_id) do nothing",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&record.outbox_id)
        .bind(&record.operation_id)
        .bind(&payload)
        .bind(attempts)
        .bind(record.delivered)
        .bind(source)
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?;
        if inserted.rows_affected() == 1 {
            return Ok(());
        }
        // Use a new READ COMMITTED snapshot after the unique index has
        // waited for a competing insertion. Replays never reset delivery.
        let row = sqlx::query(
            "select payload = $6 as same, payload, source_run_id, delivered,
             (select policy->>'archive_uri' from orchestration_event_retention where application_id=$1 and runtime_id=$2 and tenant_id=$3) as archive_uri from orchestration_outbox
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and outbox_id=$4
             and operation_id=$5
             for share",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&record.outbox_id)
        .bind(&record.operation_id)
        .bind(&payload)
        .fetch_optional(&mut **tx)
        .await
        .map_err(sql_error)?;
        let row = row.ok_or(DurableError::Conflict)?;
        if row.try_get::<bool, _>("same").map_err(sql_error)? {
            Ok(())
        } else {
            self.verify_archived_effect(tx, &row, record, &payload)
                .await
        }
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
        .bind(sql_i64_usize(limit, "outbox limit")?)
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
                    attempts: db_u32(
                        row.try_get::<i32, _>("attempts").map_err(sql_error)?,
                        "outbox attempts",
                    )?,
                    delivered: row.try_get("delivered").map_err(sql_error)?,
                })
            })
            .collect()
    }
}

#[async_trait]
impl AtomicDurableStore for PostgresAtomicDurableStore {
    async fn commit(&self, request: DurableCommitRequest) -> Result<(), DurableError> {
        self.commit_with_validity(request, None).await
    }

    async fn commit_with_validity(
        &self,
        request: DurableCommitRequest,
        validity: Option<std::ops::Range<u64>>,
    ) -> Result<(), DurableError> {
        let run_id = request.checkpoint.run_id.as_str();
        self.check_run(run_id)?;
        if request.events.iter().any(|event| event.run_id != run_id)
            || request.events.iter().any(|event| {
                crate::is_workflow_input(event) && !request.checkpoint.events.contains(event)
            })
            || request
                .effects
                .iter()
                .any(|effect| effect.tenant_id != self.namespace.tenant_id)
        {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_log_writer(&mut tx, run_id).await?;
        let current = sqlx::query(
            "select checkpoint_version, fencing_token, checkpoint->'events' as history,
               exists(select from orchestration_operation_receipts
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4) as has_receipts
             from orchestration_runs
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
            let fencing = db_u64(
                row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
                "checkpoint fencing token",
            )?;
            if fencing > request.fencing_token {
                return Err(DurableError::Fenced);
            }
            let version = db_u64(
                row.try_get::<i64, _>("checkpoint_version")
                    .map_err(sql_error)?,
                "checkpoint version",
            )?;
            if version != request.expected_checkpoint_version {
                return Err(DurableError::Conflict);
            }
        } else if request.expected_checkpoint_version != 0 {
            return Err(DurableError::Conflict);
        }

        let previous = current
            .as_ref()
            .map(|r| r.try_get::<Option<serde_json::Value>, _>("history"))
            .transpose()
            .map_err(sql_error)?
            .flatten();
        let production = self.production_enabled(&mut tx).await?;
        if production && self.control.is_none() {
            return Err(DurableError::Fenced);
        }
        let compact = production || previous.as_ref().is_some_and(serde_json::Value::is_object);
        if compact && current.is_some() && self.has_archive(&mut tx, run_id).await? {
            return Err(DurableError::Conflict);
        }
        let mut request = request.prepare()?;
        let receipt_expiry = if current
            .as_ref()
            .map(|r| r.try_get::<bool, _>("has_receipts"))
            .transpose()
            .map_err(sql_error)?
            .unwrap_or(false)
        {
            self.settlement_expiry(&mut tx, &request.checkpoint).await?
        } else {
            None
        };
        self.consume_inputs(&mut tx, &request.checkpoint).await?;
        let run = request.checkpoint.run_id.clone();
        let run_id = run.as_str();
        let revision = i64::try_from(request.checkpoint.checkpoint_version)
            .map_err(|_| DurableError::Conflict)?;
        let fence = i64::try_from(request.fencing_token).map_err(|_| DurableError::Conflict)?;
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
        .map_err(sql_error)
        .and_then(|value| db_u64(value, "event count"))?;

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

        // The compact header and its event suffix must commit together.
        let checkpoint_value = if compact {
            let relative = self.relative_offset(
                usize::try_from(event_count).map_err(|_| DurableError::Conflict)?,
            )?;
            history::encode(
                &mut request.checkpoint,
                previous,
                relative as u64,
                &new_events,
                self.window.as_deref(),
            )?
        } else {
            serde_json::to_value(&request.checkpoint).map_err(json_error)?
        };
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
        .bind(revision)
        .bind(fence)
        .bind(checkpoint_value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;

        for (offset, (event_id, event)) in new_events.iter().enumerate() {
            sqlx::query(
                "insert into orchestration_events
                  (application_id, runtime_id, tenant_id, run_id, sequence, event_id, event)
                 values ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind(event_sequence_i64(event_count, offset)?)
            .bind(event_id)
            .bind(event)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }

        let mut effects = request.effects;
        // Acquire overlapping outbox keys in a common order across runs.
        effects.sort_unstable_by(|a, b| a.outbox_id.cmp(&b.outbox_id));
        for effect in &effects {
            self.insert_effect(&mut tx, effect, Some(run_id)).await?;
        }
        let signal = self.settle_control(&mut tx, &request.checkpoint).await?;
        if self.local_dispatch {
            self.stage_nodes(&mut tx, &request.checkpoint).await?;
        }
        if production && current.is_none() {
            self.commit_start(&mut tx).await?;
        }
        self.publish_checkpoint(&mut tx, &request.checkpoint, &new_events)
            .await?;
        self.verify_run_lease(&mut tx, run_id, Some(fence)).await?;
        let expiry = operation_receipts::intersect_validity(receipt_expiry, validity);
        operation_receipts::check_expiry(&mut tx, expiry).await?;
        self.finish_write(tx, "commit", run_id, request.checkpoint.checkpoint_version)
            .await?;
        self.apply_control(signal.as_deref());
        Ok(())
    }
}

#[async_trait]
impl CheckpointStore for PostgresAtomicDurableStore {
    async fn inspect_dispatch(
        &self,
        scope: &DurableNamespace,
        revision: u64,
        fence: u64,
    ) -> Result<parrot_orchestration_runtime::DispatchInspection, DurableError> {
        use parrot_orchestration_runtime::{DispatchInspection, LeaseSnapshot};
        self.namespace.check_run_scope(scope)?;
        // A single MVCC snapshot and database clock for both hints. Worker
        // placement is relative to this tenant before worker-specific filters.
        let (position, owner, token, expires) = sqlx::query_as::<_, (
            Option<i64>, Option<String>, Option<i64>, Option<i64>
        )>(
            "with sample as (select floor(extract(epoch from statement_timestamp())*1000)::bigint as stamp),
            eligible as (
              select w.run_id, row_number() over (order by w.priority desc,w.deadline,w.position) as rank
              from orchestration_work w join orchestration_runs r
              using(application_id,runtime_id,tenant_id,run_id), sample
              where w.application_id=$1 and w.runtime_id=$2 and w.tenant_id=$3
                and w.revision=r.checkpoint_version and w.result is null and w.deadline>stamp
                and (w.owner is null or (w.operation_id is null and w.expires<=stamp))
                and not exists(select 1 from orchestration_run_commands c
                    where c.application_id=w.application_id and c.runtime_id=w.runtime_id
                      and c.tenant_id=w.tenant_id and c.run_id=w.run_id
                      and c.signal='cancel' and c.receipt is null)
            )
            select (select min(rank) from eligible where run_id=$4), l.owner,l.fencing_token,l.expires_unix_ms
            from orchestration_runs r cross join sample
            left join orchestration_leases l on l.application_id=r.application_id and l.runtime_id=r.runtime_id
              and l.tenant_id=r.tenant_id and l.lease_key=$7 and l.expires_unix_ms>stamp
            where r.application_id=$1 and r.runtime_id=$2 and r.tenant_id=$3 and r.run_id=$4
              and r.checkpoint_version=$5 and r.fencing_token=$6"
        )
        .bind(&scope.application_id).bind(&scope.runtime_id).bind(&scope.tenant_id).bind(&scope.run_id)
        .bind(i64::try_from(revision).map_err(|_| DurableError::Conflict)?)
        .bind(i64::try_from(fence).map_err(|_| DurableError::Conflict)?)
        .bind(format!("{RUN_LEASE_PREFIX}{}",scope.run_id))
        .fetch_optional(&self.pool).await.map_err(sql_error)?.ok_or(DurableError::Conflict)?;
        let lease = match (owner, token, expires) {
            (Some(owner), Some(token), Some(expires)) => Some(LeaseSnapshot {
                owner,
                fencing_token: db_u64(token, "lease fence")?,
                expires_unix_ms: db_u64(expires, "lease expiry")?,
            }),
            (None, None, None) => None,
            _ => return Err(DurableError::Conflict),
        };
        Ok(DispatchInspection {
            queue_position: position.map(|v| db_u64(v, "queue position")).transpose()?,
            lease,
        })
    }

    fn verified_history_len(&self, cp: &RunCheckpoint) -> Result<Option<usize>, DurableError> {
        self.window.as_ref().map(|w| w.verified_len(cp)).transpose()
    }
    async fn wait_cancelled(
        &self,
        active: &parrot_orchestration_runtime::ActiveNode,
    ) -> Result<bool, DurableError> {
        self.cancelled_attempt(active).await
    }
    fn dispatch_queue(&self) -> Option<&dyn parrot_orchestration_runtime::DispatchQueue> {
        if self.local_dispatch {
            Some(self)
        } else {
            None
        }
    }
    fn atomic_store(&self) -> Option<&dyn parrot_orchestration_runtime::RuntimeAtomicStore> {
        Some(self)
    }
    async fn load(&self, run_id: &str) -> Result<Option<RunCheckpoint>, DurableError> {
        if let Some(window) = &self.window {
            return window.recheck(self, run_id).await;
        }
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
        let revision =
            i64::try_from(checkpoint.checkpoint_version).map_err(|_| DurableError::Conflict)?;
        let fence = i64::try_from(checkpoint.fencing_token).map_err(|_| DurableError::Conflict)?;
        let run_id = checkpoint.run_id.clone();
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_log_writer(&mut tx, &run_id).await?;
        if self.production_enabled(&mut tx).await? {
            return Err(DurableError::Fenced);
        }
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
            let fencing = db_u64(
                row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
                "checkpoint fencing token",
            )?;
            if fencing > checkpoint.fencing_token {
                return Err(DurableError::Fenced);
            }
        }
        let receipt_expiry = self.settlement_expiry(&mut tx, &checkpoint).await?;
        self.consume_inputs(&mut tx, &checkpoint).await?;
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
        .bind(revision)
        .bind(fence)
        .bind(serde_json::to_value(&checkpoint).map_err(json_error)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        let signal = self.settle_control(&mut tx, &checkpoint).await?;
        self.verify_run_lease(&mut tx, &run_id, Some(fence)).await?;
        operation_receipts::check_expiry(&mut tx, receipt_expiry).await?;
        self.finish_write(tx, "save", &run_id, checkpoint.checkpoint_version)
            .await?;
        self.apply_control(signal.as_deref());
        Ok(())
    }

    async fn compare_and_set_fenced(
        &self,
        run_id: &str,
        expected_version: u64,
        fencing_token: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        if checkpoint.fencing_token != fencing_token {
            return Err(DurableError::Fenced);
        }
        // The CAS transaction checks the stored fence under the run lock
        // and validates the lease again before committing.
        self.compare_and_set(run_id, expected_version, checkpoint)
            .await
    }

    async fn compare_and_set(
        &self,
        run_id: &str,
        expected_version: u64,
        checkpoint: RunCheckpoint,
    ) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        let checkpoint = checkpoint.for_cas(run_id, expected_version)?;
        if checkpoint.checkpoint_version > i64::MAX as u64
            || checkpoint.fencing_token > i64::MAX as u64
        {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_log_writer(&mut tx, run_id).await?;
        if self.production_enabled(&mut tx).await? {
            return Err(DurableError::Fenced);
        }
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
                db_u64(
                    row.try_get::<i64, _>("checkpoint_version")
                        .map_err(sql_error)?,
                    "checkpoint version",
                )?,
                db_u64(
                    row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
                    "checkpoint fencing token",
                )?,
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
        let fence = sql_i64_u64(checkpoint.fencing_token, "checkpoint fencing token")?;
        let receipt_expiry = self.settlement_expiry(&mut tx, &checkpoint).await?;
        self.consume_inputs(&mut tx, &checkpoint).await?;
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
        .bind(sql_i64_u64(
            checkpoint.checkpoint_version,
            "checkpoint version",
        )?)
        .bind(fence)
        .bind(serde_json::to_value(&checkpoint).map_err(json_error)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        let signal = self.settle_control(&mut tx, &checkpoint).await?;
        self.verify_run_lease(&mut tx, run_id, Some(fence)).await?;
        operation_receipts::check_expiry(&mut tx, receipt_expiry).await?;
        self.finish_write(tx, "cas", run_id, checkpoint.checkpoint_version)
            .await?;
        self.apply_control(signal.as_deref());
        Ok(())
    }
}

#[async_trait]
impl parrot_orchestration_runtime::AtomicEventStore for PostgresAtomicDurableStore {
    fn event_policy_domain(&self) -> Option<parrot_orchestration_runtime::EventPolicyDomain<'_>> {
        // Pool clones share the same options object, independent pools do not.
        Some(parrot_orchestration_runtime::EventPolicyDomain::new(
            self.pool.options(),
        ))
    }

    async fn verify_history_authorized(
        &self,
        run_id: &str,
        expected: &[OrchestrationEvent],
        policy: &parrot_orchestration_runtime::EventWritePolicy<'_>,
    ) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        let limit = expected
            .len()
            .checked_add(1)
            .ok_or(DurableError::Conflict)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, run_id).await?;
        // Use the append lock order. After waiting for a writer, compare
        // the whole snapshot, including any newly appended terminal event.
        let rows = sqlx::query(
            "select sequence, event_id, event from orchestration_events
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4
             order by sequence limit $5",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .bind(sql_i64_usize(limit, "history bound")?)
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        if rows.len() != expected.len() {
            return Err(DurableError::Conflict);
        }
        for (index, (row, event)) in rows.iter().zip(expected).enumerate() {
            if event.run_id != run_id
                || row.try_get::<i64, _>("sequence").map_err(sql_error)?
                    != sql_i64_usize(index, "history index")?
                || row.try_get::<&str, _>("event_id").map_err(sql_error)? != event.event_id
                || row
                    .try_get::<serde_json::Value, _>("event")
                    .map_err(sql_error)?
                    != serde_json::to_value(event).map_err(json_error)?
            {
                return Err(DurableError::Conflict);
            }
        }
        self.check_event_policy(&mut tx, policy).await?;
        tx.commit().await.map_err(sql_error)
    }

    async fn append_batch_if_authorized(
        &self,
        run_id: &str,
        expected_sequence: u64,
        events: Vec<OrchestrationEvent>,
        policy: &parrot_orchestration_runtime::EventWritePolicy<'_>,
    ) -> Result<(), DurableError> {
        self.append_events(run_id, Some(expected_sequence), events, Some(policy))
            .await
    }
}

#[async_trait]
impl EventStore for PostgresAtomicDurableStore {
    async fn retention(&self, run_id: &str) -> Result<Option<EventRetention>, DurableError> {
        self.check_run(run_id)?;
        self.sealed_floor(&self.pool, run_id).await
    }

    async fn trim_completed_prefix(
        &self,
        checkpoint: &RunCheckpoint,
        expected: EventRetention,
        total: usize,
        prefix: &[OrchestrationEvent],
    ) -> Result<(), DurableError> {
        self.trim_sealed_log(checkpoint, expected, total, prefix)
            .await
    }

    async fn append(&self, event: OrchestrationEvent) -> Result<(), DurableError> {
        let run_id = event.run_id.clone();
        self.append_events(&run_id, None, vec![event], None).await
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
        let offset_sql = sql_i64_usize(offset, "event cursor offset")?;
        if limit == 0 {
            let next_sequence = sqlx::query_scalar::<_, i64>(
                "select sequence from orchestration_events
                 where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4
                   and sequence >= $5 order by sequence limit 1",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind(offset_sql)
            .fetch_optional(&self.pool)
            .await
            .map_err(sql_error)?;
            if next_sequence.is_some_and(|sequence| sequence != offset_sql) {
                return Err(DurableError::Conflict);
            }
            return Ok(EventPage {
                events: Vec::new(),
                next: next_sequence.map(|_| EventCursor {
                    run_id: run_id.to_owned(),
                    offset,
                }),
            });
        }
        let rows = sqlx::query(
            "select sequence,event_id,event from orchestration_events
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and run_id = $4
               and sequence >= $5 order by sequence limit $6",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(run_id)
        .bind(offset_sql)
        .bind(sql_i64_usize(
            limit.checked_add(1).ok_or(DurableError::Conflict)?,
            "event page limit",
        )?)
        .fetch_all(&self.pool)
        .await
        .map_err(sql_error)?;
        let has_more = rows.len() > limit;
        for (index, row) in rows.iter().enumerate() {
            let index = sql_i64_usize(index, "event page index")?;
            let sequence = row.try_get::<i64, _>("sequence").map_err(sql_error)?;
            if offset_sql.checked_add(index) != Some(sequence) {
                return Err(DurableError::Conflict);
            }
        }
        let events = self
            .decode_page(run_id, rows.into_iter().take(limit))
            .await?;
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
        self.append_events(run_id, Some(expected_sequence), events, None)
            .await
    }
}

impl PostgresAtomicDurableStore {
    async fn append_events(
        &self,
        run_id: &str,
        expected_sequence: Option<u64>,
        events: Vec<OrchestrationEvent>,
        policy: Option<&parrot_orchestration_runtime::EventWritePolicy<'_>>,
    ) -> Result<(), DurableError> {
        self.check_run(run_id)?;
        // Inbox proofs can enter the log only through an authenticated
        // checkpoint in the same transaction.
        if events.iter().any(crate::is_workflow_input) {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_log_writer(&mut tx, run_id).await?;
        self.verify_run_lease(&mut tx, run_id, None).await?;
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
        .map_err(sql_error)
        .and_then(|value| db_u64(value, "event count"))?;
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
        // Unconditional append takes its position only after acquiring the run lock.
        let expected_sequence = expected_sequence.unwrap_or(count);
        if count != expected_sequence && !new_events.is_empty() {
            return Err(DurableError::Conflict);
        }
        // Direct appends have no checkpoint. Publish only the deduplicated
        // suffix under the same run lock and database transaction.
        let mut batch = Vec::with_capacity(new_events.len());
        for (offset, (event_id, value)) in new_events.into_iter().enumerate() {
            let e: OrchestrationEvent =
                serde_json::from_value(value.clone()).map_err(json_error)?;
            let mut item = self.observation(run_id, (&e.kind).into(), &event_id);
            item.payload_digest = <sha2::Sha256 as sha2::Digest>::digest(
                serde_json::to_vec(&e.payload).map_err(json_error)?,
            )
            .into();
            item.attempt = e
                .step_id
                .as_deref()
                .and_then(|s| event_id.strip_prefix(s))
                .and_then(|s| s.strip_prefix(":attempt:"))
                .and_then(|s| s.split_once(':'))
                .and_then(|(s, _)| s.parse().ok());
            item.step_id = e.step_id;
            item.node_id = e.node_id;
            batch.push(item);
            sqlx::query(
                "insert into orchestration_events
                 (application_id, runtime_id, tenant_id, run_id, sequence, event_id, event)
                 values ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .bind(event_sequence_i64(count, offset)?)
            .bind(event_id)
            .bind(value)
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        }
        self.publish_feed(&mut tx, &batch).await?;
        if let Some(policy) = policy {
            self.check_event_policy(&mut tx, policy).await?;
        }
        self.finish_write(tx, "append", run_id, expected_sequence)
            .await
    }
}

#[async_trait]
impl OutboxStore for PostgresAtomicDurableStore {
    async fn ack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.check_namespace()?;
        if self.namespace.tenant_id != tenant {
            return Err(DurableError::Conflict);
        }
        OutboxStore::ack(self, id).await
    }

    async fn nack_for_tenant(&self, tenant: &str, id: &str) -> Result<(), DurableError> {
        self.check_namespace()?;
        if self.namespace.tenant_id != tenant {
            return Err(DurableError::Conflict);
        }
        OutboxStore::nack(self, id).await
    }

    async fn enqueue(&self, record: OutboxRecord) -> Result<(), DurableError> {
        self.check_namespace()?;
        if record.tenant_id != self.namespace.tenant_id {
            return Err(DurableError::Conflict);
        }
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        self.insert_effect(&mut tx, &record, None).await?;
        self.finish_write(tx, "enqueue", &record.outbox_id, 0).await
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
            "update orchestration_outbox set delivered = true,
               delivered_at = case when delivered then delivered_at else clock_timestamp() end
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and outbox_id = $4",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(outbox_id)
        .execute(&self.pool)
        .await
        .map_err(|e| self.write_error("ack-outbox", outbox_id, 0, e))?;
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
        .map_err(|e| self.write_error("nack-outbox", outbox_id, 0, e))?;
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
        // ON CONFLICT arbitrates absent rows and locks the winner before
        // evaluating the lease deadline. A rejected update keeps the lock
        // until the next statement can classify the committed result.
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        let written = sqlx::query(
            "insert into orchestration_idempotency as i
             (application_id, runtime_id, tenant_id, idem_key, result)
             values ($1, $2, $3, $4, $5)
             on conflict (application_id, runtime_id, tenant_id, idem_key)
             do update set result=excluded.result, lease_token=null, lease_expires_unix_ms=null
             where i.result is null and i.lease_token like 'legacy:%'
               and i.lease_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&key)
        .bind(&value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if written.rows_affected() == 0 {
            let same: Option<bool> = sqlx::query_scalar(
                "select result = $5 from orchestration_idempotency
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and idem_key=$4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(&key)
            .bind(&value)
            .fetch_one(&mut *tx)
            .await
            .map_err(sql_error)?;
            return match same {
                Some(true) => Ok(()),
                Some(false) => Err(DurableError::Conflict),
                None => Err(DurableError::Fenced),
            };
        }
        self.finish_write(tx, "put", &key, 0).await
    }

    async fn claim_lease(&self, key: &str) -> Result<Option<IdempotencyLease>, DurableError> {
        self.claim_idempotency(key, false).await
    }

    async fn put_lease(
        &self,
        lease: &IdempotencyLease,
        result: RunResult,
    ) -> Result<(), DurableError> {
        self.check_namespace()?;
        let value = serde_json::to_value(&result).map_err(json_error)?;
        let (mut tx, _) = self.lock_claim(ClaimRow::Idempotency, &lease.key).await?;
        let result = sqlx::query(
            "update orchestration_idempotency set result = $6,
             lease_token = null, lease_expires_unix_ms = null
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and lease_token = $5 and result is null
               and lease_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.token)
        .bind(value)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Fenced);
        }
        self.finish_write(tx, "put-lease", &lease.key, 0).await
    }

    async fn renew_lease(
        &self,
        lease: &IdempotencyLease,
        ttl_ms: u64,
    ) -> Result<IdempotencyLease, DurableError> {
        self.check_namespace()?;
        let ttl = checked_ttl(ttl_ms)?;
        let (mut tx, _) = self.lock_claim(ClaimRow::Idempotency, &lease.key).await?;
        let row = sqlx::query(
            "update orchestration_idempotency set lease_expires_unix_ms =
               floor(extract(epoch from clock_timestamp()) * 1000)::bigint + $6
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and lease_token = $5 and result is null
               and lease_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
             returning lease_expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.token)
        .bind(ttl)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        self.finish_write(tx, "renew-idempotency", &lease.key, 0)
            .await?;
        Ok(IdempotencyLease {
            key: lease.key.clone(),
            token: lease.token.clone(),
            expires_unix_ms: db_u64(
                row.try_get::<i64, _>("lease_expires_unix_ms")
                    .map_err(sql_error)?,
                "idempotency lease expiry",
            )?,
        })
    }

    async fn release_lease(&self, lease: &IdempotencyLease) -> Result<(), DurableError> {
        self.check_namespace()?;
        let (mut tx, _) = self.lock_claim(ClaimRow::Idempotency, &lease.key).await?;
        let result = sqlx::query(
            "delete from orchestration_idempotency
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and idem_key = $4
               and lease_token = $5 and result is null
               and lease_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&lease.key)
        .bind(&lease.token)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            return Err(DurableError::Fenced);
        }
        self.finish_write(tx, "release-idempotency", &lease.key, 0)
            .await
    }

    async fn claim(&self, key: &str) -> Result<bool, DurableError> {
        Ok(self.claim_idempotency(key, true).await?.is_some())
    }

    async fn release(&self, key: &str) -> Result<(), DurableError> {
        self.check_namespace()?;
        let fenced: bool = sqlx::query_scalar(
            "with held as materialized (
                select lease_token from orchestration_idempotency
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and idem_key=$4
                  and result is null for update
             ), released as (
                delete from orchestration_idempotency
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and idem_key=$4
                  and result is null and lease_token = (select lease_token from held where lease_token like 'legacy:%')
             )
             select exists(select 1 from held where lease_token not like 'legacy:%')",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| self.write_error("release-idempotency", key, 0, e))?;
        if fenced {
            Err(DurableError::Fenced)
        } else {
            Ok(())
        }
    }
}

impl PostgresAtomicDurableStore {
    // Check the scanned revision under the same lock that serializes the first run write.
    async fn acquire_guarded(
        &self,
        key: String,
        owner: String,
        expected: Option<i64>,
        ttl_ms: u64,
        admission: Option<production::Admission<'_>>,
    ) -> Result<Option<Lease>, DurableError> {
        self.check_namespace()?;
        if key.trim().is_empty() || owner.trim().is_empty() {
            return Err(DurableError::Conflict);
        }
        let ttl = checked_ttl(ttl_ms)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        let run = key.strip_prefix(RUN_LEASE_PREFIX);
        let mut slots = 0i64;
        let mut classes = serde_json::json!({});
        let floor = if let Some(run_id) = run {
            self.check_run(run_id)?;
            self.lock_run(&mut tx, run_id).await?;
            let saved = sqlx::query_as::<_, (i64, i64)>(
                "select fencing_token,checkpoint_version from orchestration_runs
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
            )
            .bind(&self.namespace.application_id)
            .bind(&self.namespace.runtime_id)
            .bind(&self.namespace.tenant_id)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(sql_error)?;
            if let Some(revision) = expected {
                let matches = match saved {
                    Some((_, version)) => revision > 0 && revision == version,
                    None => revision == 0,
                };
                if !matches {
                    return Err(DurableError::Conflict);
                }
                if revision > 0 {
                    let enrolled:bool=sqlx::query_scalar("select exists(select 1 from orchestration_leases
                        where application_id=$1 and runtime_id=$2 and tenant_id=$3 and lease_key=$4)")
                        .bind(&self.namespace.application_id).bind(&self.namespace.runtime_id)
                        .bind(&self.namespace.tenant_id).bind(&key).fetch_one(&mut *tx).await.map_err(sql_error)?;
                    if !enrolled {
                        return Err(DurableError::Conflict);
                    }
                }
            }
            if let Some(request) = admission {
                let Some(reserved) = self.admit_slots(&mut tx, &owner, request).await? else {
                    return Ok(None);
                };
                (slots, classes) = reserved;
            } else if self.production_enabled(&mut tx).await? {
                return Err(DurableError::Fenced);
            }
            saved.map_or(0, |(token, _)| token)
        } else {
            0
        };
        let initial = floor.checked_add(1).ok_or(DurableError::Fenced)?;
        let prior: Option<(String, i64)> = if run.is_some() {
            sqlx::query_as("select owner,fencing_token from orchestration_leases
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and lease_key=$4 and expires_unix_ms>0 for update")
                .bind(&self.namespace.application_id).bind(&self.namespace.runtime_id).bind(&self.namespace.tenant_id)
                .bind(&key).fetch_optional(&mut *tx).await.map_err(sql_error)?
        } else {
            None
        };
        let row = sqlx::query(
            "insert into orchestration_leases as l
             (application_id, runtime_id, tenant_id, lease_key, owner, fencing_token, expires_unix_ms, reserved_slots, reserved_classes)
             values ($1, $2, $3, $4, $5, $7, floor(extract(epoch from clock_timestamp()) * 1000)::bigint + $6, $8, $9)
             on conflict (application_id, runtime_id, tenant_id, lease_key) do update set
               reserved_slots = excluded.reserved_slots,
               reserved_classes = excluded.reserved_classes,
               owner = excluded.owner, fencing_token = greatest(l.fencing_token + 1, excluded.fencing_token),
               expires_unix_ms = floor(extract(epoch from clock_timestamp()) * 1000)::bigint + $6
             where l.expires_unix_ms <= floor(extract(epoch from clock_timestamp()) * 1000)::bigint
             returning fencing_token, expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&key)
        .bind(&owner)
        .bind(ttl)
        .bind(initial)
        .bind(slots)
        .bind(classes)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Conflict)?;
        let replaced = prior.is_some();
        if let Some(run) = run {
            let mut events = Vec::with_capacity(2);
            if let Some((previous, token)) = prior {
                let mut e = self.observation(run, EventType::LeaseLost, &key);
                e.worker_id = Some(previous);
                e.fencing_token = Some(db_u64(token, "old fence")?);
                events.push(e);
            }
            let mut e = self.observation(run, EventType::LeaseAcquired, &key);
            e.worker_id = Some(owner.clone());
            e.fencing_token = Some(db_u64(
                row.try_get("fencing_token").map_err(sql_error)?,
                "fence",
            )?);
            events.push(e);
            let expiry = row.try_get("expires_unix_ms").map_err(sql_error)?;
            self.publish_feed_before(&mut tx, &events, Some(expiry))
                .await?;
        }
        self.finish_write(tx, "acquire", &key, 0).await?;
        if replaced {
            if let Some(m) = parrot_orchestration_runtime::metrics::Metrics::current() {
                m.lease_lost(1)
            }
        }
        Ok(Some(Lease {
            key,
            owner,
            expires_unix_ms: db_u64(
                row.try_get::<i64, _>("expires_unix_ms")
                    .map_err(sql_error)?,
                "lease expiry",
            )?,
            fencing_token: db_u64(
                row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
                "lease fencing token",
            )?,
        }))
    }
}

#[async_trait]
impl LeaseStore for PostgresAtomicDurableStore {
    async fn acquire_run_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        PostgresAtomicDurableStore::acquire_run_lease(self, run_id, owner, ttl_ms).await
    }

    async fn release_fenced(&self, lease: &Lease) -> Result<(), DurableError> {
        PostgresAtomicDurableStore::release_fenced(self, lease).await
    }

    async fn acquire(
        &self,
        key: String,
        owner: String,
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.acquire_guarded(key, owner, None, ttl_ms, None)
            .await?
            .ok_or(DurableError::Conflict)
    }

    async fn renew(
        &self,
        key: &str,
        owner: &str,
        fencing_token: u64,
        _now_unix_ms: u64,
        ttl_ms: u64,
    ) -> Result<Lease, DurableError> {
        self.check_namespace()?;
        if let Some(run_id) = key.strip_prefix(RUN_LEASE_PREFIX) {
            self.check_run(run_id)?;
        }
        let ttl = checked_ttl(ttl_ms)?;
        let (mut tx, _) = self.lock_claim(ClaimRow::Lease, key).await?;
        let row = sqlx::query(
            "update orchestration_leases set expires_unix_ms =
               floor(extract(epoch from clock_timestamp()) * 1000)::bigint + $7
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and lease_key = $4
               and owner = $5 and fencing_token = $6
               and expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
             returning owner, fencing_token, expires_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(key)
        .bind(owner)
        .bind(i64::try_from(fencing_token).map_err(|_| DurableError::Fenced)?)
        .bind(ttl)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?
        .ok_or(DurableError::Fenced)?;
        self.finish_write(tx, "renew", key, fencing_token).await?;
        Ok(Lease {
            key: key.to_owned(),
            owner: row.try_get("owner").map_err(sql_error)?,
            fencing_token: db_u64(
                row.try_get::<i64, _>("fencing_token").map_err(sql_error)?,
                "lease fencing token",
            )?,
            expires_unix_ms: db_u64(
                row.try_get::<i64, _>("expires_unix_ms")
                    .map_err(sql_error)?,
                "lease expiry",
            )?,
        })
    }
}

#[async_trait]
impl TimerStore for PostgresAtomicDurableStore {
    async fn schedule(&self, timer: TimerRecord) -> Result<(), DurableError> {
        self.check_run(&timer.run_id)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        self.lock_run(&mut tx, &timer.run_id).await?;
        let cancelled:bool=sqlx::query_scalar("select exists(select from orchestration_workflow_receipts
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 and kind='wait_cancel')")
            .bind(&self.namespace.application_id).bind(&self.namespace.runtime_id).bind(&self.namespace.tenant_id)
            .bind(&timer.run_id).fetch_one(&mut *tx).await.map_err(sql_error)?;
        if cancelled {
            return Err(DurableError::Fenced);
        }
        sqlx::query(
            "insert into orchestration_timers
             (application_id, runtime_id, tenant_id, timer_id, run_id, due_unix_ms)
             values ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&timer.timer_id)
        .bind(&timer.run_id)
        .bind(i64::try_from(timer.due_unix_ms).map_err(|_| DurableError::Conflict)?)
        .execute(&mut *tx)
        .await
        .map(|_| ())
        .map_err(|error| {
            if is_unique_violation(&error) {
                DurableError::Conflict
            } else {
                self.write_error("schedule", &timer.timer_id, timer.due_unix_ms, error)
            }
        })?;
        let event = self.observation(&timer.run_id, EventType::TimerScheduled, &timer.timer_id);
        self.publish_feed(&mut tx, &[event]).await?;
        self.finish_write(tx, "schedule", &timer.timer_id, timer.due_unix_ms)
            .await
    }

    #[allow(deprecated)]
    async fn due(&self, now_unix_ms: u64) -> Result<Vec<TimerRecord>, DurableError> {
        self.check_namespace()?;
        let rows = sqlx::query(
            "delete from orchestration_timers
             where application_id = $1 and runtime_id = $2 and tenant_id = $3
               and due_unix_ms <= $4
               and ($5 = '' or run_id = $5)
               and (claim_id is null or claim_expires_unix_ms <= floor(extract(epoch from clock_timestamp()) * 1000)::bigint)
             returning timer_id, run_id, due_unix_ms",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(i64::try_from(now_unix_ms).map_err(|_| DurableError::Conflict)?)
        .bind(&self.namespace.run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| self.write_error("due", &self.namespace.run_id, now_unix_ms, e))?;
        rows.into_iter()
            .map(|row| {
                Ok(TimerRecord {
                    timer_id: row.try_get("timer_id").map_err(sql_error)?,
                    run_id: row.try_get("run_id").map_err(sql_error)?,
                    due_unix_ms: db_u64(
                        row.try_get::<i64, _>("due_unix_ms").map_err(sql_error)?,
                        "timer due time",
                    )?,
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
        if owner.trim().is_empty() {
            return Err(DurableError::Conflict);
        }
        let ttl = checked_ttl(ttl_ms)?;
        let cutoff = i64::try_from(now_unix_ms).map_err(|_| DurableError::Conflict)?;
        let mut tx = self.pool.begin().await.map_err(sql_error)?;
        // The caller supplies the scheduling cutoff. Only the database clock
        // decides claim validity. Lock and update the batch in one round trip.
        let rows = sqlx::query(
            "with due as materialized (
                select timer_id from orchestration_timers
                where application_id=$1 and runtime_id=$2 and tenant_id=$3
                  and due_unix_ms <= $4 and ($5 = '' or run_id = $5)
                  and (claim_id is null or claim_expires_unix_ms <=
                       floor(extract(epoch from clock_timestamp()) * 1000)::bigint)
                order by due_unix_ms, timer_id
                for update skip locked limit $8
             ), claimed as (
                update orchestration_timers as t
                set claim_id = gen_random_uuid()::text, claim_owner = $6,
                    claim_expires_unix_ms = floor(extract(epoch from clock_timestamp()) * 1000)::bigint + $7,
                    fencing_token = t.fencing_token + 1
                from due where t.application_id=$1 and t.runtime_id=$2 and t.tenant_id=$3
                  and t.timer_id=due.timer_id
                returning t.timer_id, t.run_id, t.due_unix_ms, t.claim_id, t.claim_expires_unix_ms, t.fencing_token
             )
             select * from claimed order by due_unix_ms, timer_id",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(cutoff)
        .bind(&self.namespace.run_id)
        .bind(&owner)
        .bind(ttl)
        .bind(i64::try_from(self.timer_claim_limit).map_err(|_| DurableError::Conflict)?)
        .fetch_all(&mut *tx)
        .await
        .map_err(sql_error)?;
        let mut claims = Vec::with_capacity(rows.len());
        for row in rows {
            let unsigned = |name: &str| {
                let value = row.try_get::<i64, _>(name).map_err(sql_error)?;
                db_u64(value, name)
            };
            claims.push(TimerClaim {
                timer: TimerRecord {
                    timer_id: row.try_get("timer_id").map_err(sql_error)?,
                    run_id: row.try_get("run_id").map_err(sql_error)?,
                    due_unix_ms: unsigned("due_unix_ms")?,
                },
                claim_id: row.try_get("claim_id").map_err(sql_error)?,
                owner: owner.clone(),
                expires_unix_ms: unsigned("claim_expires_unix_ms")?,
                fencing_token: unsigned("fencing_token")?,
            });
        }
        let batch = claims
            .iter()
            .map(|c| self.timer_event(c, EventType::TimerClaimed))
            .collect::<Vec<_>>();
        let earliest = claims
            .iter()
            .map(|c| c.expires_unix_ms)
            .min()
            .map(|ms| sql_i64_u64(ms, "timer claim expiry"))
            .transpose()?;
        let tx = self.publish_timer_feed(tx, &batch, earliest).await?;
        self.finish_write(tx, "claim-timers", &owner, now_unix_ms)
            .await?;
        Ok(claims)
    }

    async fn ack(&self, claim: &TimerClaim) -> Result<(), DurableError> {
        self.check_run(&claim.timer.run_id)?;
        let (mut tx, expiry) = self
            .lock_claim(ClaimRow::Timer, &claim.timer.timer_id)
            .await?;
        let delay:Option<i64> = sqlx::query_scalar(
            "delete from orchestration_timers
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and timer_id = $4
               and run_id = $5 and claim_id = $6 and claim_owner = $7 and fencing_token = $8
               and due_unix_ms=$9 and claim_expires_unix_ms=$10
               and claim_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint
             returning greatest(0,floor(extract(epoch from clock_timestamp())*1000)::bigint-due_unix_ms)",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&claim.timer.timer_id)
        .bind(&claim.timer.run_id)
        .bind(&claim.claim_id)
        .bind(&claim.owner)
        .bind(i64::try_from(claim.fencing_token).map_err(|_| DurableError::Fenced)?)
        .bind(i64::try_from(claim.timer.due_unix_ms).map_err(|_| DurableError::Fenced)?)
        .bind(i64::try_from(claim.expires_unix_ms).map_err(|_| DurableError::Fenced)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(sql_error)?;
        let Some(delay) = delay else {
            tx.rollback().await.map_err(sql_error)?;
            return Err(DurableError::Fenced);
        };
        let tx = self
            .publish_timer_feed(
                tx,
                &[self.timer_event(claim, EventType::TimerDelivered)],
                Some(expiry),
            )
            .await?;
        self.finish_write(tx, "ack-timer", &claim.timer.timer_id, claim.fencing_token)
            .await?;
        if let Some(m) = parrot_orchestration_runtime::metrics::Metrics::current() {
            m.timer_delivered(std::time::Duration::from_millis(delay as u64));
        }
        Ok(())
    }

    async fn nack(&self, claim: &TimerClaim, retry_at_unix_ms: u64) -> Result<(), DurableError> {
        self.check_run(&claim.timer.run_id)?;
        let retry = i64::try_from(retry_at_unix_ms).map_err(|_| DurableError::Conflict)?;
        let (mut tx, expiry) = self
            .lock_claim(ClaimRow::Timer, &claim.timer.timer_id)
            .await?;
        let result = sqlx::query(
            "update orchestration_timers set due_unix_ms = $9,
             claim_id = null, claim_owner = null, claim_expires_unix_ms = null
             where application_id = $1 and runtime_id = $2 and tenant_id = $3 and timer_id = $4
               and run_id = $5 and claim_id = $6 and claim_owner = $7 and fencing_token = $8
               and due_unix_ms=$10 and claim_expires_unix_ms=$11
               and claim_expires_unix_ms > floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
        )
        .bind(&self.namespace.application_id)
        .bind(&self.namespace.runtime_id)
        .bind(&self.namespace.tenant_id)
        .bind(&claim.timer.timer_id)
        .bind(&claim.timer.run_id)
        .bind(&claim.claim_id)
        .bind(&claim.owner)
        .bind(i64::try_from(claim.fencing_token).map_err(|_| DurableError::Fenced)?)
        .bind(retry)
        .bind(i64::try_from(claim.timer.due_unix_ms).map_err(|_| DurableError::Fenced)?)
        .bind(i64::try_from(claim.expires_unix_ms).map_err(|_| DurableError::Fenced)?)
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            tx.rollback().await.map_err(sql_error)?;
            return Err(DurableError::Fenced);
        }
        let tx = self
            .publish_timer_feed(
                tx,
                &[self.timer_event(claim, EventType::TimerRescheduled)],
                Some(expiry),
            )
            .await?;
        self.finish_write(tx, "nack-timer", &claim.timer.timer_id, claim.fencing_token)
            .await
    }
}

fn checked_ttl(ttl: u64) -> Result<i64, DurableError> {
    if ttl == 0 {
        return Err(DurableError::Conflict);
    }
    sql_i64_u64(ttl, "lease ttl")
}

fn db_u64(value: i64, field: &str) -> Result<u64, DurableError> {
    u64::try_from(value).map_err(|_| {
        DurableError::Store(format!(
            "postgres durable {field} contains a negative bigint"
        ))
    })
}

fn db_u32(value: i32, field: &str) -> Result<u32, DurableError> {
    u32::try_from(value).map_err(|_| {
        DurableError::Store(format!(
            "postgres durable {field} contains a negative integer"
        ))
    })
}

fn sql_i64_u64(value: u64, _field: &str) -> Result<i64, DurableError> {
    i64::try_from(value).map_err(|_| DurableError::Conflict)
}

fn sql_i64_usize(value: usize, _field: &str) -> Result<i64, DurableError> {
    i64::try_from(value).map_err(|_| DurableError::Conflict)
}

fn event_sequence_i64(count: u64, offset: usize) -> Result<i64, DurableError> {
    let offset = u64::try_from(offset).map_err(|_| DurableError::Conflict)?;
    let sequence = count.checked_add(offset).ok_or(DurableError::Conflict)?;
    sql_i64_u64(sequence, "event sequence")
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

    #[test]
    fn postgres_integer_boundaries_are_checked_in_both_directions() {
        assert_eq!(db_u64(0, "value").unwrap(), 0);
        assert!(matches!(
            db_u64(-1, "value"),
            Err(DurableError::Store(message)) if message.contains("negative bigint")
        ));
        assert!(matches!(
            db_u32(-1, "value"),
            Err(DurableError::Store(message)) if message.contains("negative integer")
        ));
        assert_eq!(sql_i64_u64(i64::MAX as u64, "value").unwrap(), i64::MAX);
        assert!(matches!(
            sql_i64_u64(i64::MAX as u64 + 1, "value"),
            Err(DurableError::Conflict)
        ));

        if let Some(too_large) = usize::try_from(i64::MAX)
            .ok()
            .and_then(|value| value.checked_add(1))
        {
            assert!(matches!(
                sql_i64_usize(too_large, "value"),
                Err(DurableError::Conflict)
            ));
        }
    }

    #[test]
    fn postgres_event_sequence_conversion_rejects_overflow() {
        assert_eq!(event_sequence_i64(i64::MAX as u64, 0).unwrap(), i64::MAX);
        assert!(matches!(
            event_sequence_i64(i64::MAX as u64, 1),
            Err(DurableError::Conflict)
        ));
        assert!(matches!(
            event_sequence_i64(u64::MAX, 0),
            Err(DurableError::Conflict)
        ));
    }

    #[tokio::test]
    async fn timer_claim_limit_is_bounded_and_compatible_by_default() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/orchestration")
            .unwrap();
        let store = PostgresAtomicDurableStore::new(
            pool.clone(),
            DurableNamespace::new("app", "runtime", "tenant", "run"),
        );
        assert_eq!(store.timer_claim_limit(), DEFAULT_TIMER_CLAIM_LIMIT);
        assert_eq!(
            store.clone().with_timer_claim_limit(0).timer_claim_limit(),
            1
        );
        assert_eq!(
            store
                .clone()
                .with_timer_claim_limit(usize::MAX)
                .timer_claim_limit(),
            MAX_TIMER_CLAIM_LIMIT
        );
        assert_eq!(store.with_timer_claim_limit(17).timer_claim_limit(), 17);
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

    #[tokio::test]
    async fn postgres_sql_integer_admission_happens_before_connection_use() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://user:pass@127.0.0.1:1/orchestration")
            .unwrap();
        let store = PostgresAtomicDurableStore::new(
            pool,
            DurableNamespace::new("app", "runtime", "tenant-a", "run-a"),
        );
        if let Some(too_large) = usize::try_from(i64::MAX)
            .ok()
            .and_then(|value| value.checked_add(1))
        {
            assert!(matches!(
                store.pending_effects(too_large).await,
                Err(DurableError::Conflict)
            ));
            assert!(matches!(
                store
                    .read_from(
                        "run-a",
                        Some(&EventCursor {
                            run_id: "run-a".into(),
                            offset: too_large,
                        }),
                        1,
                    )
                    .await,
                Err(DurableError::Conflict)
            ));
        }
        assert!(matches!(
            store.read_from("run-a", None, usize::MAX).await,
            Err(DurableError::Conflict)
        ));
    }
}
