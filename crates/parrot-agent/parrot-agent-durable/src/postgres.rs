//! PostgreSQL storage shared by independent Agent workers.
//! Bind one instance to a trusted application, runtime and tenant.
use super::*;
pub use sqlx::PgPool;
use sqlx::{Postgres, Transaction};
mod ledger;
mod sessions;

pub const POSTGRES_SCHEMA: &str = r#"
create table if not exists parrot_agent_claims (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    operation_id text not null, fingerprint text not null, result bytea,
    primary key(application_id,runtime_id,tenant_id,operation_id)
);
alter table parrot_agent_claims add column if not exists metered_tool boolean not null default false;
alter table parrot_agent_claims add column if not exists output_denied boolean not null default false;
create table if not exists parrot_agent_tool_budgets (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    session_id text not null, turn_id text not null, account bytea not null,
    primary key(application_id,runtime_id,tenant_id,session_id,turn_id)
);
create table if not exists parrot_agent_children (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    child_id text not null, binding bytea check (octet_length(binding)=32),
    revision bigint not null check (revision>=0), record bytea not null,
    primary key(application_id,runtime_id,tenant_id,child_id)
);
alter table parrot_agent_children add column if not exists journal_required boolean not null default false;
alter table parrot_agent_children add column if not exists unjournaled_confirmed boolean not null default false;
create table if not exists parrot_agent_journals (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    run_id text not null, revision bigint not null check (revision>0), journal bytea not null,
    primary key(application_id,runtime_id,tenant_id,run_id)
);
create table if not exists parrot_agent_sessions (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    session_id text not null, revision bigint not null check (revision>0),
    generation bigint not null check (generation between 1 and revision), document bytea not null,
    primary key(application_id,runtime_id,tenant_id,session_id)
);
create table if not exists parrot_agent_session_receipts (
    application_id text not null, runtime_id text not null, tenant_id text not null,
    session_id text not null, operation_id text not null,
    binding bytea not null check (octet_length(binding)=32),
    revision bigint not null check (revision>0),
    generation bigint not null check (generation between 1 and revision),
    primary key(application_id,runtime_id,tenant_id,session_id,operation_id),
    foreign key(application_id,runtime_id,tenant_id,session_id)
        references parrot_agent_sessions(application_id,runtime_id,tenant_id,session_id)
);
"#;

#[derive(Clone)]
pub struct PostgresAgentStore {
    pool: PgPool,
    application: String,
    runtime: String,
    tenant: String,
    turn: Option<ledger::TurnBinding>,
}

fn db_error(error: sqlx::Error) -> StoreError {
    let code = error
        .as_database_error()
        .and_then(|e| e.code())
        .map(|s| s.into_owned());
    StoreError::Failure(format!(
        "agent database error ({})",
        code.as_deref().unwrap_or("transport or codec")
    ))
}

fn valid_id(value: &str) -> Result<(), StoreError> {
    if value.trim().is_empty() || value.len() > 1024 || value.contains('\0') {
        Err(StoreError::Failure("invalid agent store identity".into()))
    } else {
        Ok(())
    }
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, StoreError> {
    serde_json::to_vec(value).map_err(|_| StoreError::Failure("cannot encode agent record".into()))
}

fn invalid() -> StoreError {
    StoreError::Failure("invalid stored agent record".into())
}

fn validate_child(record: &ChildRunRecord) -> Result<(), StoreError> {
    for id in [
        &record.child_run_id,
        &record.parent_run_id,
        &record.node_id,
        &record.step_id,
    ] {
        valid_id(id)?;
    }
    match (&record.status, &record.result, &record.error) {
        (ChildRunStatus::Running, None, None) => Ok(()),
        (ChildRunStatus::Completed, Some(value), None) => {
            value.validate(Default::default()).map_err(|_| invalid())
        }
        (ChildRunStatus::Failed | ChildRunStatus::Cancelled, None, _) => Ok(()),
        _ => Err(invalid()),
    }
}

fn child(bytes: &[u8], id: &str) -> Result<ChildRunRecord, StoreError> {
    let record: ChildRunRecord = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    if record.child_run_id != id {
        return Err(invalid());
    }
    validate_child(&record)?;
    Ok(record)
}

async fn finish(tx: Transaction<'_, Postgres>, id: &str) -> Result<(), StoreError> {
    tx.commit()
        .await
        .map_err(|_| StoreError::CommitUnknown(id.into()))
}

impl PostgresAgentStore {
    pub fn new(
        pool: PgPool,
        application: &str,
        runtime: &str,
        tenant: &str,
    ) -> Result<Self, StoreError> {
        for id in [application, runtime, tenant] {
            valid_id(id)?;
        }
        Ok(Self {
            pool,
            application: application.into(),
            runtime: runtime.into(),
            tenant: tenant.into(),
            turn: None,
        })
    }

    pub async fn migrate(&self) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        sqlx::query("select pg_advisory_xact_lock(hashtext('parrot-agent-schema'))")
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        sqlx::raw_sql(POSTGRES_SCHEMA)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        finish(tx, "agent schema").await
    }

    /// Classify one audited legacy record in this store's namespace.
    /// Stop old writers and check external logs before choosing Unjournaled.
    /// A successful change fences earlier writers with a new revision.
    pub async fn migrate_child_journal_mode(
        &self,
        expected: &ChildRunRecord,
        binding: Option<[u8; 32]>,
        revision: u64,
        mode: ChildJournalMode,
    ) -> Result<u64, StoreError> {
        let id = &expected.child_run_id;
        valid_id(id)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let (body, digest, current, required, confirmed): (Vec<u8>, Option<Vec<u8>>, i64, bool, bool) =
            sqlx::query_as(
                "select record,binding,revision,journal_required,unjournaled_confirmed
                 from parrot_agent_children
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 for update",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let mut saved = ChildRunEnvelope {
            record: child(&body, id)?,
            binding: digest
                .map(|d| d.try_into().map_err(|_| invalid()))
                .transpose()?,
            revision: u64::try_from(current).map_err(|_| invalid())?,
            journal_required: required,
            unjournaled_confirmed: confirmed,
        };
        // Journal commits acquire the child row first. Read again after
        // acquiring it to include a concurrent writer that just committed.
        let local: bool = sqlx::query_scalar(
            "select exists(select from parrot_agent_journals
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if saved.migrate_mode(expected, binding, revision, mode, local)? {
            let updated = sqlx::query(
                "update parrot_agent_children set journal_required=$5,unjournaled_confirmed=$6,revision=$7
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 and revision=$8",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(id)
            .bind(saved.journal_required)
            .bind(saved.unjournaled_confirmed)
            .bind(i64::try_from(saved.revision).map_err(|_| invalid())?)
            .bind(current)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if updated.rows_affected() != 1 {
                return Err(invalid());
            }
        }
        finish(tx, id).await?;
        Ok(saved.revision)
    }

    fn scope(&self, app: &str, runtime: &str, tenant: &str) -> Result<(), StoreError> {
        if self.application != app || self.runtime != runtime || self.tenant != tenant {
            return Err(StoreError::Failure("agent namespace mismatch".into()));
        }
        Ok(())
    }

    async fn admit_inner(
        &self,
        record: ChildRunRecord,
        binding: Option<[u8; 32]>,
        journal_required: bool,
    ) -> Result<ChildRunAdmission, StoreError> {
        validate_child(&record)?;
        if record.status != ChildRunStatus::Running {
            return Err(invalid());
        }
        let id = &record.child_run_id;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let created = sqlx::query(
            "insert into parrot_agent_children
          (application_id,runtime_id,tenant_id,child_id,binding,revision,record,journal_required,unjournaled_confirmed)
          values($1,$2,$3,$4,$5,0,$6,$7,not $7) on conflict do nothing",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .bind(binding.as_ref().map(|b| b.as_slice()))
        .bind(encode(&record)?)
        .bind(journal_required)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?
        .rows_affected()
            == 1;
        if created {
            finish(tx, id).await?;
            return Ok(ChildRunAdmission::Created(record));
        }
        let (saved, body): (Option<Vec<u8>>, Vec<u8>) = sqlx::query_as(
            "select binding,record from parrot_agent_children
          where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 for update",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if saved.as_deref() != binding.as_ref().map(|b| b.as_slice()) {
            return Err(StoreError::Failure("child request binding conflict".into()));
        }
        let existing = child(&body, id)?;
        ensure_child_identity(&existing, &record)?;
        tx.commit().await.map_err(db_error)?;
        Ok(ChildRunAdmission::Existing(existing))
    }

    async fn change(
        &self,
        record: ChildRunRecord,
        expected: u64,
        quarantine: bool,
    ) -> Result<u64, StoreError> {
        validate_child(&record)?;
        let id = &record.child_run_id;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let (revision, bytes): (i64, Vec<u8>) = sqlx::query_as(
            "select revision,record from parrot_agent_children
          where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 for update",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::NotFound(id.clone()))?;
        let actual = u64::try_from(revision).map_err(|_| invalid())?;
        if actual != expected {
            return Err(StoreError::VersionConflict { actual, expected });
        }
        let existing = child(&bytes, id)?;
        ensure_child_identity(&existing, &record)?;
        if quarantine {
            if existing.status != ChildRunStatus::Completed
                || record.status != ChildRunStatus::Failed
                || record.error.as_ref().is_none_or(|s| s.trim().is_empty())
            {
                return Err(StoreError::Failure("invalid quarantine transition".into()));
            }
        } else {
            ensure_terminal_unchanged(&existing, &record)?;
            let journal: Option<(i64, Vec<u8>)> = sqlx::query_as(
                "select revision,journal from parrot_agent_journals
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update")
                .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id)
                .fetch_optional(&mut *tx).await.map_err(db_error)?;
            if let Some((rev, body)) = journal {
                let run: Journal = serde_json::from_slice(&body).map_err(|_| invalid())?;
                validate_journal(&run, id, u64::try_from(rev).map_err(|_| invalid())?)?;
                let consistent = match run.status {
                    JournalStatus::Completed => {
                        record.status == ChildRunStatus::Completed
                            && record.result.as_ref() == Some(&run.checkpoint.state.value)
                    }
                    JournalStatus::Failed => record.status == ChildRunStatus::Failed,
                    JournalStatus::Cancelled => record.status == ChildRunStatus::Cancelled,
                    // A queue lease can expire while a node is committing a billable
                    // effect. A matching child revision alone is not a receipt.
                    JournalStatus::Executing
                    | JournalStatus::ProviderPending { .. }
                    | JournalStatus::ProviderReserved { .. } => false,
                    JournalStatus::Ready | JournalStatus::Paused => true,
                };
                if !consistent {
                    return Err(StoreError::Failure(
                        "child outcome conflicts with journal".into(),
                    ));
                }
            }
        }
        let next = revision.checked_add(1).ok_or_else(invalid)?;
        let updated=sqlx::query("update parrot_agent_children set revision=$5,record=$6
           where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 and revision=$7")
            .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id).bind(next).bind(encode(&record)?).bind(revision)
            .execute(&mut *tx).await.map_err(db_error)?;
        if updated.rows_affected() != 1 {
            return Err(invalid());
        }
        finish(tx, id).await?;
        Ok(next as u64)
    }
}

#[async_trait]
impl ChildRunStore for PostgresAgentStore {
    async fn admit_journaled(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_inner(record, Some(binding), true).await
    }

    async fn requires_journal(&self, id: &str) -> Result<bool, StoreError> {
        valid_id(id)?;
        sqlx::query_scalar(
            "select journal_required or not unjournaled_confirmed or exists(
                select from parrot_agent_journals
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)
             from parrot_agent_children
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .map_err(db_error)
    }

    async fn read_bound(
        &self,
        id: &str,
        binding: [u8; 32],
    ) -> Result<Option<(ChildRunRecord, u64)>, StoreError> {
        valid_id(id)?;
        let row: Option<(Option<Vec<u8>>, Vec<u8>, i64)> = sqlx::query_as(
            "select binding,record,revision from parrot_agent_children
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        let Some((Some(saved), bytes, revision)) = row else {
            return Ok(None);
        };
        if saved != binding {
            return Err(StoreError::Failure("child request binding conflict".into()));
        }
        Ok(Some((
            child(&bytes, id)?,
            u64::try_from(revision).map_err(|_| invalid())?,
        )))
    }
    fn validate_scope(&self, app: &str, runtime: &str, tenant: &str) -> Result<(), StoreError> {
        self.scope(app, runtime, tenant)
    }
    async fn admit(&self, record: ChildRunRecord) -> Result<ChildRunRecord, StoreError> {
        match self.admit_inner(record, None, false).await? {
            ChildRunAdmission::Created(record) | ChildRunAdmission::Existing(record) => Ok(record),
        }
    }
    async fn admit_with_status(
        &self,
        record: ChildRunRecord,
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_inner(record, None, false).await
    }
    async fn admit_bound(
        &self,
        record: ChildRunRecord,
        binding: [u8; 32],
    ) -> Result<ChildRunAdmission, StoreError> {
        self.admit_inner(record, Some(binding), false).await
    }
    async fn get(&self, id: &str) -> Result<Option<ChildRunRecord>, StoreError> {
        valid_id(id)?;
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "select record from parrot_agent_children
           where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        bytes.map(|b| child(&b, id)).transpose()
    }
    async fn revision(&self, id: &str) -> Result<u64, StoreError> {
        valid_id(id)?;
        let revision: i64 = sqlx::query_scalar(
            "select revision from parrot_agent_children
           where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::NotFound(id.into()))?;
        u64::try_from(revision).map_err(|_| invalid())
    }
    async fn update(&self, _: ChildRunRecord) -> Result<(), StoreError> {
        Err(StoreError::Failure(
            "shared child updates require an expected revision".into(),
        ))
    }
    async fn update_if_revision(
        &self,
        record: ChildRunRecord,
        expected: u64,
    ) -> Result<u64, StoreError> {
        self.change(record, expected, false).await
    }
    async fn quarantine_completed_if_revision(
        &self,
        record: ChildRunRecord,
        expected: u64,
    ) -> Result<u64, StoreError> {
        self.change(record, expected, true).await
    }
}

fn validate_journal(run: &Journal, id: &str, revision: u64) -> Result<(), StoreError> {
    run.validate_usage(None)?;
    if run.checkpoint.run_id != id
        || run.checkpoint.version != revision
        || run.graph.version != run.checkpoint.graph_version
        || run.events.last().map(|e| e.identity().1) != run.checkpoint.last_event_id.as_deref()
        || !matches!(run.events.first(), Some(AgentEvent::RunStarted { .. }))
        || run.events.iter().any(|e| e.identity().0 != id)
    {
        return Err(invalid());
    }
    Ok(())
}

#[async_trait]
impl RunJournal for PostgresAgentStore {
    fn validate_journal_scope(
        &self,
        app: &str,
        runtime: &str,
        tenant: &str,
    ) -> Result<(), StoreError> {
        self.scope(app, runtime, tenant)
    }
    async fn restore(&self, id: &str) -> Result<Journal, StoreError> {
        valid_id(id)?;
        let (rev, bytes): (i64, Vec<u8>) = sqlx::query_as(
            "select revision,journal from parrot_agent_journals
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .ok_or_else(|| StoreError::NotFound(id.into()))?;
        let run: Journal = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        validate_journal(&run, id, u64::try_from(rev).map_err(|_| invalid())?)?;
        Ok(run)
    }
    async fn commit(&self, run: &mut Journal) -> Result<(), StoreError> {
        let id = &run.checkpoint.run_id;
        valid_id(id)?;
        let expected = run.checkpoint.version;
        validate_journal(run, id, expected)?;
        let next = i64::try_from(expected)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(invalid)?;
        let mut candidate = run.clone();
        candidate.checkpoint.version = next as u64;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        // Use the child-before-journal lock order on both sides of the handoff.
        let parent: Option<Vec<u8>> = sqlx::query_scalar(
            "select record from parrot_agent_children
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and child_id=$4 for update",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some(body) = parent {
            if child(&body, id)?.status != ChildRunStatus::Running {
                return Err(StoreError::Failure("child already settled".into()));
            }
        }
        let saved: Option<(i64, Vec<u8>)> = sqlx::query_as(
            "select revision,journal from parrot_agent_journals
            where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4 for update",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some((revision, bytes)) = saved {
            let actual = u64::try_from(revision).map_err(|_| invalid())?;
            if actual != expected {
                return Err(StoreError::VersionConflict { actual, expected });
            }
            let prior: Journal = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            validate_journal(&prior, id, actual)?;
            run.validate_usage(Some(&prior))?;
            if matches!(
                prior.status,
                JournalStatus::Completed | JournalStatus::Cancelled | JournalStatus::Failed
            ) || !run.events.starts_with(&prior.events)
                || run.graph.id != prior.graph.id
                || (prior.graph != run.graph
                    && (!matches!(prior.status, JournalStatus::Ready | JournalStatus::Paused)
                        || run.graph.version <= prior.graph.version))
            {
                return Err(invalid());
            }
        } else if expected != 0 {
            return Err(StoreError::NotFound(id.clone()));
        }
        let changed=sqlx::query("insert into parrot_agent_journals(application_id,runtime_id,tenant_id,run_id,revision,journal)
            values($1,$2,$3,$4,$5,$6) on conflict(application_id,runtime_id,tenant_id,run_id)
            do update set revision=excluded.revision,journal=excluded.journal
            where parrot_agent_journals.revision=$7")
            .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id)
            .bind(next).bind(encode(&candidate)?).bind(next-1)
            .execute(&mut *tx).await.map_err(db_error)?;
        if changed.rows_affected() != 1 {
            let actual: i64 = sqlx::query_scalar(
                "select revision from parrot_agent_journals
                where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
            return Err(StoreError::VersionConflict {
                actual: actual as u64,
                expected,
            });
        }
        finish(tx, id).await?;
        *run = candidate;
        Ok(())
    }
}
