use super::{ArchiveObject, ArchiveStore, Error, MAX_BYTES};
use async_trait::async_trait;
use sqlx::PgPool;

/// Apply once as a migration. Workers need SELECT and INSERT on this table.
/// Use a separate owner, a trusted search_path and an isolated application DB.
/// The trigger protects ordinary SQL operations, not privileged DDL or backups.
pub const ARCHIVE_SCHEMA: &str = r#"
create table if not exists decision_audit_archive_v1 (
    operation_id text primary key check (operation_id ~ '^[0-9a-f]{64}$'),
    version bigint generated always as identity unique,
    retain_until_ms bigint not null check (retain_until_ms > 0),
    body bytea not null check (octet_length(body) between 1 and 16777216)
);
create or replace function decision_archive_reject_mutation_v1() returns trigger
language plpgsql as $$
begin
    raise exception 'immutable decision archive' using errcode = '55000';
end
$$;
do $$
begin
    if not exists (select 1 from pg_trigger where tgrelid = 'decision_audit_archive_v1'::regclass
        and tgname = 'decision_archive_no_mutation_v1') then
        create trigger decision_archive_no_mutation_v1
        before update or delete or truncate on decision_audit_archive_v1
        for each statement execute function decision_archive_reject_mutation_v1();
    end if;
end
$$;
"#;

#[derive(Clone)]
pub struct PostgresArchiveStore {
    pool: PgPool,
}

impl PostgresArchiveStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

fn unavailable(_: sqlx::Error) -> Error {
    Error::Store("archive database unavailable".into())
}

#[async_trait]
impl ArchiveStore for PostgresArchiveStore {
    async fn create_if_absent(
        &self,
        key: &str,
        bytes: &[u8],
        retain_until_ms: u64,
    ) -> Result<(), Error> {
        if bytes.is_empty() || bytes.len() > MAX_BYTES {
            return Err(super::malformed());
        }
        let until = i64::try_from(retain_until_ms).map_err(|_| super::malformed())?;
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        sqlx::query(
            "insert into decision_audit_archive_v1 (operation_id,retain_until_ms,body)
                     values ($1,$2,$3) on conflict (operation_id) do nothing",
        )
        .bind(key)
        .bind(until)
        .bind(bytes)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        // Check the database clock after any wait on a concurrent insert.
        let valid: bool = sqlx::query_scalar(
            "select retain_until_ms >= $2
            and retain_until_ms > extract(epoch from clock_timestamp()) * 1000
            from decision_audit_archive_v1 where operation_id=$1",
        )
        .bind(key)
        .bind(until)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        if !valid {
            return Err(Error::Store("insufficient archive retention".into()));
        }
        tx.commit().await.map_err(|_| Error::Unknown {
            operation_id: key.into(),
            reason: "archive commit acknowledgement lost".into(),
        })
    }

    async fn read(&self, key: &str) -> Result<Option<ArchiveObject>, Error> {
        let row: Option<(i64, i64, Vec<u8>)> = sqlx::query_as(
            "select version,retain_until_ms,body from decision_audit_archive_v1 where operation_id=$1")
            .bind(key).fetch_optional(&self.pool).await.map_err(unavailable)?;
        row.map(|(version, until, bytes)| {
            Ok(ArchiveObject {
                version: version.to_string(),
                retain_until_ms: u64::try_from(until).map_err(|_| super::malformed())?,
                bytes,
            })
        })
        .transpose()
    }
}
