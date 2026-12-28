use super::*;
use sqlx::{PgPool, Postgres, Row, Transaction};

mod archive;
mod producer;
pub use archive::{ProviderStreamArchive, StreamArchiveError, StreamArchiveReport};

pub const PROVIDER_STREAM_SCHEMA: &str = r#"
create table if not exists agent_provider_streams(
 scope text not null, tenant text not null, provider text not null, request_id text not null,
 principal text not null, request bytea, intent bytea not null,
 writer bytea not null, reader bytea not null,
 expires timestamptz not null,
 status text not null check (status in ('running','finished','unknown','cancelled')),
 produced bigint not null default 0, confirmed bigint not null default 0,
 last_ack bytea,
 primary key(scope,tenant,provider,request_id),
 check(confirmed>=0 and confirmed<=produced and produced-confirmed<=8)
);
alter table agent_provider_streams add column if not exists archive_digest bytea;
alter table agent_provider_streams add column if not exists touched timestamptz not null default now();
create index if not exists agent_provider_cold on agent_provider_streams(scope,tenant,provider,greatest(expires,touched),request_id)
 where request is not null and archive_digest is null;
create index if not exists agent_provider_active on agent_provider_streams(scope,provider,expires) where status='running';
create table if not exists agent_provider_frames(
 scope text not null, tenant text not null, provider text not null, request_id text not null,
 seq bigint not null, body bytea not null, digest bytea not null,
 primary key(scope,tenant,provider,request_id,seq),
 foreign key(scope,tenant,provider,request_id) references agent_provider_streams(scope,tenant,provider,request_id)
);
"#;

type Tx<'a> = Transaction<'a, Postgres>;
type ResultRow<T> = Result<T, sqlx::Error>;

#[derive(Clone)]
pub struct PostgresProviderStreamServer {
    provider: SharedProvider,
    db: PgPool,
    scope: String,
    capacity: i64,
    lifetime: i64,
}

impl PostgresProviderStreamServer {
    /// Scope must be identical on all replicas serving the same deployment.
    pub fn new(
        provider: SharedProvider,
        db: PgPool,
        scope: String,
        capacity: NonZeroUsize,
        max_lifetime: Duration,
    ) -> Result<Self, ProviderError> {
        if !valid_id(&scope)
            || !valid_id(provider.id())
            || !(1..=86_400_000).contains(&max_lifetime.as_millis())
        {
            return Err(ProviderError::InvalidRequest(
                "invalid durable stream configuration".into(),
            ));
        }
        Ok(Self {
            provider,
            db,
            scope,
            capacity: i64::try_from(capacity.get())
                .map_err(|_| ProviderError::InvalidRequest("invalid stream capacity".into()))?,
            lifetime: max_lifetime.as_millis() as i64,
        })
    }

    /// Both identities come from the authenticated actor transport. Check live
    /// permissions on every pull, including a replay after reader takeover.
    pub async fn handle(
        &self,
        tenant: &str,
        principal: &str,
        cmd: DurableStreamCommand,
        authorize: impl FnOnce(&ModelRequest) -> bool,
    ) -> DurableStreamReply {
        let DurableStreamCommand {
            id,
            sequence,
            action,
        } = cmd;
        let body = if tenant != id.tenant
            || id.provider != self.provider.id()
            || !valid_id(principal)
            || !valid_id(tenant)
            || !valid_id(&id.request)
            || sequence > i64::MAX as u64
        {
            Response::Unknown
        } else {
            self.dispatch(&id, sequence as i64, principal, action, authorize)
                .await
                .unwrap_or(Response::Unknown)
        };
        DurableStreamReply { id, sequence, body }
    }

    async fn dispatch(
        &self,
        id: &Id,
        seq: i64,
        principal: &str,
        action: Command,
        authorize: impl FnOnce(&ModelRequest) -> bool,
    ) -> ResultRow<Response> {
        if let Command::Attach {
            create,
            request,
            lifetime_ms,
        } = action
        {
            let Some(model) = self.decode(id, &request) else {
                return Ok(Response::Unknown);
            };
            if seq != 0 || lifetime_ms == 0 || !authorize(&model) {
                return Ok(Response::Unknown);
            }
            let digest = Sha256::digest(&request);
            if !create {
                let cursor:Option<i64>=sqlx::query_scalar("update agent_provider_streams set reader=$7,touched=clock_timestamp()
                    where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and principal=$5 and intent=$6
                    and status<>'cancelled' and archive_digest is null returning confirmed")
                    .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                    .bind(principal).bind(digest.as_slice()).bind(id.nonce.as_slice())
                    .fetch_optional(&self.db).await?;
                return Ok(cursor.map_or(Response::Unknown, |n| Response::Attached(n as u64)));
            }
            let lifetime = self
                .lifetime
                .min(i64::try_from(lifetime_ms).unwrap_or(i64::MAX));
            return self.start(id, principal, request, model, lifetime).await;
        }
        let mut tx = self.db.begin().await?;
        let row=sqlx::query("select request,intent,produced,confirmed,last_ack,status,expires>clock_timestamp() as live
            from agent_provider_streams where scope=$1 and tenant=$2 and provider=$3 and request_id=$4
            and principal=$5 and reader=$6 and archive_digest is null for update")
            .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
            .bind(principal).bind(id.nonce.as_slice()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            return Ok(Response::Unknown);
        };
        let status: &str = row.try_get("status")?;
        let produced: i64 = row.try_get("produced")?;
        let confirmed: i64 = row.try_get("confirmed")?;
        let done = status == "finished" && produced == confirmed;
        if matches!(action, Command::Cancel) {
            if status == "running" && row.try_get::<bool, _>("live")? {
                sqlx::query(
                    "update agent_provider_streams set status='cancelled',request=null
                    where scope=$1 and tenant=$2 and provider=$3 and request_id=$4",
                )
                .bind(&self.scope)
                .bind(&id.tenant)
                .bind(&id.provider)
                .bind(&id.request)
                .execute(&mut *tx)
                .await?;
                sqlx::query("delete from agent_provider_frames where scope=$1 and tenant=$2 and provider=$3 and request_id=$4")
                    .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                    .execute(&mut *tx).await?;
                tx.commit().await?;
                return Ok(Response::Confirmed);
            }
            return Ok(if status == "cancelled" {
                Response::Confirmed
            } else {
                Response::Unknown
            });
        }
        if status == "cancelled" {
            return Ok(Response::Unknown);
        }
        if !done {
            let Some(raw) = row.try_get::<Option<Vec<u8>>, _>("request")? else {
                return Ok(Response::Unknown);
            };
            if Sha256::digest(&raw).as_slice() != row.try_get::<Vec<u8>, _>("intent")?
                || !self.decode(id, &raw).is_some_and(|r| authorize(&r))
            {
                return Ok(Response::Unknown);
            }
        }
        if let Command::Ack(digest) = action {
            if confirmed.checked_sub(1) == Some(seq)
                && row.try_get::<Option<Vec<u8>>, _>("last_ack")?.as_deref()
                    == Some(digest.as_slice())
            {
                return Ok(Response::Confirmed);
            }
        }
        if seq != confirmed {
            return Ok(Response::Unknown);
        }
        if done && matches!(action, Command::Read) {
            return Ok(Response::Done);
        }
        if seq == produced {
            return Ok(
                if status == "running"
                    && row.try_get::<bool, _>("live")?
                    && matches!(action, Command::Read)
                {
                    Response::Pending
                } else {
                    Response::Unknown
                },
            );
        }
        let Some((bytes, digest)) = self.frame(&mut tx, id, seq).await? else {
            return Ok(Response::Unknown);
        };
        match action {
            Command::Read => {
                // The consumer may be committing this frame outside PostgreSQL.
                sqlx::query(
                    "update agent_provider_streams set touched=clock_timestamp()
                    where scope=$1 and tenant=$2 and provider=$3 and request_id=$4",
                )
                .bind(&self.scope)
                .bind(&id.tenant)
                .bind(&id.provider)
                .bind(&id.request)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(Response::Event(bytes, digest))
            }
            Command::Ack(expected) if digest == expected => {
                sqlx::query("update agent_provider_streams set confirmed=confirmed+1,last_ack=$5,touched=clock_timestamp(),
                    request=case when status='finished' and confirmed+1=produced then null else request end
                    where scope=$1 and tenant=$2 and provider=$3 and request_id=$4")
                    .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                    .bind(digest.as_slice()).execute(&mut *tx).await?;
                let deleted=sqlx::query("delete from agent_provider_frames where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and seq=$5 and digest=$6")
                    .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                    .bind(seq).bind(digest.as_slice()).execute(&mut *tx).await?;
                if deleted.rows_affected() != 1 {
                    return Ok(Response::Unknown);
                }
                tx.commit().await?;
                Ok(Response::Confirmed)
            }
            _ => Ok(Response::Unknown),
        }
    }

    fn decode(&self, id: &Id, bytes: &[u8]) -> Option<ModelRequest> {
        if bytes.len() > gateway::MAX_BYTES {
            return None;
        }
        let r: ModelRequest = serde_json::from_slice(bytes).ok()?;
        let c = self.provider.capabilities();
        (tenant(&r) == Some(id.tenant.as_str())
            && r.request_id == id.request
            && c.streaming
            && c.supports_parts(&r.messages)
            && (r.tools.is_empty() || c.tool_calling)
            && (r.output_schema.is_none() || c.structured_output)
            && r.messages
                .iter()
                .all(|m| m.validate(Default::default()).is_ok()))
        .then_some(r)
    }

    async fn frame(
        &self,
        tx: &mut Tx<'_>,
        id: &Id,
        seq: i64,
    ) -> ResultRow<Option<(Vec<u8>, [u8; 32])>> {
        let row: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "select body,digest from agent_provider_frames
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and seq=$5",
        )
        .bind(&self.scope)
        .bind(&id.tenant)
        .bind(&id.provider)
        .bind(&id.request)
        .bind(seq)
        .fetch_optional(&mut **tx)
        .await?;
        Ok(row.and_then(|(bytes, digest)| {
            let expected = frame_digest(id, seq as u64, &bytes);
            (digest == expected).then_some((bytes, expected))
        }))
    }
}
