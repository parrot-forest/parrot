//! Cold storage is an explicit maintenance operation, never a model retry.
use super::*;
use thiserror::Error;

/// Tenant-pinned storage selected by the trusted host. Require encrypted,
/// durable, create-only writes (identical retries are allowed). Limit reads
/// to 34 MiB and protect orphaned uploads under the same retention policy.
/// The host supplies access control and a timeout for each maintenance job.
#[async_trait]
pub trait ProviderStreamArchive: Send + Sync {
    async fn put(&self, key: [u8; 32], bytes: &[u8])
        -> std::result::Result<(), StreamArchiveError>;
    async fn get(&self, key: [u8; 32]) -> std::result::Result<Vec<u8>, StreamArchiveError>;
}

#[derive(Debug, Error)]
pub enum StreamArchiveError {
    #[error("invalid retention scope, duration or batch size")]
    InvalidPolicy,
    #[error("provider archive verification failed")]
    Integrity,
    #[error("provider archive unavailable")]
    Storage,
    #[error("provider stream database unavailable; recheck the durable cursor")]
    Database,
}

impl From<sqlx::Error> for StreamArchiveError {
    fn from(_: sqlx::Error) -> Self {
        Self::Database
    }
}

type Result<T> = std::result::Result<T, StreamArchiveError>;
use StreamArchiveError::Integrity;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct StreamArchiveReport {
    pub archived: usize,
    pub changed: usize,
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    scope: String,
    tenant: String,
    provider: String,
    request_id: String,
    principal: String,
    terminal: bool,
    confirmed: i64,
    request: String,
    frames: Vec<String>,
}

fn check(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Integrity)
    }
}

impl Record {
    fn validate(&self, row: &sqlx::postgres::PgRow) -> Result<()> {
        let produced = row.try_get::<i64, _>("produced")?;
        let status: &str = row.try_get("status")?;
        check(
            self.version == 1
                && self.scope == row.try_get::<&str, _>("scope")?
                && self.tenant == row.try_get::<&str, _>("tenant")?
                && self.provider == row.try_get::<&str, _>("provider")?
                && self.request_id == row.try_get::<&str, _>("request_id")?
                && self.principal == row.try_get::<&str, _>("principal")?
                && matches!(status, "finished" | "unknown" | "running")
                && self.terminal == (status == "finished")
                && self.confirmed == row.try_get::<i64, _>("confirmed")?
                && (0..=produced).contains(&self.confirmed)
                && self.frames.len() <= 8
                && self.frames.len() as i64 == produced - self.confirmed
                && (!self.terminal || !self.frames.is_empty())
                && self.request.len() <= gateway::MAX_BYTES
                && Sha256::digest(self.request.as_bytes()).as_slice()
                    == row.try_get::<&[u8], _>("intent")?,
        )?;
        let request: ModelRequest = serde_json::from_str(&self.request).map_err(|_| Integrity)?;
        check(
            request.request_id == self.request_id && tenant(&request) == Some(self.tenant.as_str()),
        )?;
        let mut usage = Usage::default();
        let mut left = gateway::MAX_BYTES;
        for (i, raw) in self.frames.iter().enumerate() {
            left = left.checked_sub(raw.len()).ok_or(Integrity)?;
            let event = serde_json::from_str(raw).map_err(|_| Integrity)?;
            gateway::validate_event(&event, &self.provider, &self.request_id, &mut usage)
                .map_err(|_| Integrity)?;
            check(
                matches!(event, ProviderEvent::Completed(_))
                    == (self.terminal && i + 1 == self.frames.len()),
            )?;
        }
        Ok(())
    }
}

impl PostgresProviderStreamServer {
    /// Move idle payloads out of PostgreSQL after both production expiry and
    /// the last reader activity plus the supplied grace period. Each stream
    /// commits separately. Retry after an ambiguous result; prior commits are skipped.
    /// Only call from an authorized maintenance process for this tenant.
    pub async fn archive_expired(
        &self,
        tenant: &str,
        grace: Duration,
        limit: usize,
        archive: &dyn ProviderStreamArchive,
    ) -> Result<StreamArchiveReport> {
        let grace_ms = grace.as_nanos().div_ceil(1_000_000);
        if !valid_id(tenant)
            || !(1..=315_576_000_000).contains(&grace_ms)
            || !(1..=256).contains(&limit)
        {
            return Err(StreamArchiveError::InvalidPolicy);
        }
        let ms = grace_ms as i64;
        let ids: Vec<String> = sqlx::query_scalar("select request_id from agent_provider_streams
            where scope=$1 and tenant=$2 and provider=$3 and request is not null and archive_digest is null
            and greatest(expires,touched) <= statement_timestamp() - $4::bigint * interval '1 millisecond'
            order by greatest(expires,touched),request_id limit $5")
            .bind(&self.scope).bind(tenant).bind(self.provider.id()).bind(ms).bind(limit as i64)
            .fetch_all(&self.db).await?;
        let mut report = StreamArchiveReport::default();
        for request in ids {
            let id = Id {
                tenant: tenant.into(),
                provider: self.provider.id().into(),
                request,
                nonce: [0; 16],
            };
            if self.archive_one(&id, ms, archive).await? {
                report.archived += 1;
            } else {
                report.changed += 1;
            }
        }
        Ok(report)
    }

    async fn snapshot(
        &self,
        tx: &mut Tx<'_>,
        id: &Id,
        ms: i64,
    ) -> Result<Option<(Record, Vec<u8>, i64)>> {
        let row = sqlx::query("select *, (extract(epoch from touched)*1000000)::bigint as read_at from agent_provider_streams
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4
            and request is not null and archive_digest is null
            and greatest(expires,touched) <= clock_timestamp() - $5::bigint * interval '1 millisecond'
            for update skip locked")
            .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request).bind(ms)
            .fetch_optional(&mut **tx).await?;
        let Some(row) = row else { return Ok(None) };
        let mut record = Record {
            version: 1,
            scope: self.scope.clone(),
            tenant: id.tenant.clone(),
            provider: id.provider.clone(),
            request_id: id.request.clone(),
            principal: row.try_get("principal")?,
            terminal: row.try_get::<&str, _>("status")? == "finished",
            confirmed: row.try_get("confirmed")?,
            request: String::from_utf8(row.try_get("request")?).map_err(|_| Integrity)?,
            frames: vec![],
        };
        let produced: i64 = row.try_get("produced")?;
        check((0..=produced).contains(&record.confirmed) && produced - record.confirmed <= 8)?;
        for seq in record.confirmed..produced {
            let (body, _) = self.frame(tx, id, seq).await?.ok_or(Integrity)?;
            record
                .frames
                .push(String::from_utf8(body).map_err(|_| Integrity)?);
        }
        record.validate(&row)?;
        Ok(Some((
            record,
            row.try_get("reader")?,
            row.try_get("read_at")?,
        )))
    }

    async fn archive_one(
        &self,
        id: &Id,
        ms: i64,
        archive: &dyn ProviderStreamArchive,
    ) -> Result<bool> {
        let mut tx = self.db.begin().await?;
        let Some(initial) = self.snapshot(&mut tx, id, ms).await? else {
            return Ok(false);
        };
        tx.commit().await?;
        // Never hold a lease, row lock or pooled connection across storage I/O.
        let payload = serde_json::to_vec(&initial.0).map_err(|_| Integrity)?;
        check(payload.len() <= 34 * 1024 * 1024)?;
        let key = Sha256::digest(&payload).into();
        archive.put(key, &payload).await?;
        check(archive.get(key).await? == payload)?;
        let mut tx = self.db.begin().await?;
        if self.snapshot(&mut tx, id, ms).await?.as_ref() != Some(&initial) {
            return Ok(false);
        }
        let removed = sqlx::query("delete from agent_provider_frames where scope=$1 and tenant=$2 and provider=$3 and request_id=$4")
            .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request).execute(&mut *tx).await?;
        check(removed.rows_affected() == initial.0.frames.len() as u64)?;
        sqlx::query(
            "update agent_provider_streams set request=null,archive_digest=$5,
            status=case when status='running' then 'unknown' else status end
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4",
        )
        .bind(&self.scope)
        .bind(&id.tenant)
        .bind(&id.provider)
        .bind(&id.request)
        .bind(key.as_slice())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Restore only the original payload and unacknowledged frames. The old
    /// reader is fenced; the consumer must reattach with live authorization.
    /// Returns false when no archived record was found for this identity.
    pub async fn restore_archived(
        &self,
        tenant: &str,
        request_id: &str,
        archive: &dyn ProviderStreamArchive,
    ) -> Result<bool> {
        if !valid_id(tenant) || !valid_id(request_id) {
            return Err(StreamArchiveError::InvalidPolicy);
        }
        let id = Id {
            tenant: tenant.into(),
            provider: self.provider.id().into(),
            request: request_id.into(),
            nonce: *MessageId::new_v4().as_bytes(),
        };
        let key:Option<Vec<u8>> = sqlx::query_scalar("select archive_digest from agent_provider_streams where
            scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and archive_digest is not null")
            .bind(&self.scope).bind(tenant).bind(&id.provider).bind(request_id).fetch_optional(&self.db).await?;
        let Some(key) = key else { return Ok(false) };
        let key = <[u8; 32]>::try_from(key).map_err(|_| Integrity)?;
        let bytes = archive.get(key).await?;
        check(bytes.len() <= 34 * 1024 * 1024 && Sha256::digest(&bytes).as_slice() == key)?;
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| Integrity)?;
        let mut tx = self.db.begin().await?;
        let row=sqlx::query("select * from agent_provider_streams where scope=$1 and tenant=$2 and provider=$3
            and request_id=$4 and archive_digest=$5 and request is null and status in ('unknown','finished') for update")
            .bind(&self.scope).bind(tenant).bind(&id.provider).bind(request_id).bind(key.as_slice())
            .fetch_optional(&mut *tx).await?;
        let Some(row) = row else { return Ok(false) };
        record.validate(&row)?;
        for (i, frame) in record.frames.iter().enumerate() {
            let seq = record.confirmed + i as i64;
            let digest = frame_digest(&id, seq as u64, frame.as_bytes());
            sqlx::query("insert into agent_provider_frames(scope,tenant,provider,request_id,seq,body,digest)
                values ($1,$2,$3,$4,$5,$6,$7)")
                .bind(&self.scope).bind(tenant).bind(&id.provider).bind(request_id).bind(seq)
                .bind(frame.as_bytes()).bind(digest.as_slice()).execute(&mut *tx).await?;
        }
        sqlx::query("update agent_provider_streams set request=$5,reader=$6,archive_digest=null,touched=clock_timestamp()
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4")
            .bind(&self.scope).bind(tenant).bind(&id.provider).bind(request_id).bind(record.request.as_bytes())
            .bind(id.nonce.as_slice()).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(true)
    }
}
