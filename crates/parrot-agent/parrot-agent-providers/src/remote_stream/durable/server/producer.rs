use super::*;

impl PostgresProviderStreamServer {
    pub(super) async fn start(
        &self,
        id: &Id,
        principal: &str,
        request: Vec<u8>,
        model: ModelRequest,
        lifetime: i64,
    ) -> ResultRow<Response> {
        let mut tx = self.db.begin().await?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await?;
        sqlx::query("select pg_advisory_xact_lock(hashtextextended($1,26))")
            .bind(serde_json::json!([self.scope, id.provider]).to_string())
            .execute(&mut *tx)
            .await?;
        let exists: bool = sqlx::query_scalar(
            "select exists(select from agent_provider_streams
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4)",
        )
        .bind(&self.scope)
        .bind(&id.tenant)
        .bind(&id.provider)
        .bind(&id.request)
        .fetch_one(&mut *tx)
        .await?;
        if exists {
            return Ok(Response::Unknown);
        }
        let count: i64 = sqlx::query_scalar(
            "select count(*) from agent_provider_streams
            where scope=$1 and provider=$2 and status='running' and expires>clock_timestamp()",
        )
        .bind(&self.scope)
        .bind(&id.provider)
        .fetch_one(&mut *tx)
        .await?;
        if count >= self.capacity {
            return Ok(Response::Busy);
        }
        let expiry = tokio::time::Instant::now() + Duration::from_millis(lifetime as u64);
        sqlx::query("insert into agent_provider_streams
            (scope,tenant,provider,request_id,principal,request,intent,writer,reader,expires,status)
            values($1,$2,$3,$4,$5,$6,$7,$8,$8,clock_timestamp()+$9::bigint*interval '1 millisecond','running')")
            .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
            .bind(principal).bind(&request).bind(Sha256::digest(&request).as_slice())
            .bind(id.nonce.as_slice()).bind(lifetime).execute(&mut *tx).await?;
        tx.commit().await?;
        let server = self.clone();
        let key = id.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout_at(expiry, server.drive(&key, model)).await;
            let _=sqlx::query("update agent_provider_streams set status='unknown'
                where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and writer=$5 and status='running'")
                .bind(&server.scope).bind(&key.tenant).bind(&key.provider).bind(&key.request)
                .bind(key.nonce.as_slice()).execute(&server.db).await;
        });
        Ok(Response::Attached(0))
    }

    async fn live(&self, id: &Id) -> ResultRow<bool> {
        sqlx::query_scalar(
            "select exists(select from agent_provider_streams
            where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and writer=$5
            and status='running' and expires>clock_timestamp())",
        )
        .bind(&self.scope)
        .bind(&id.tenant)
        .bind(&id.provider)
        .bind(&id.request)
        .bind(id.nonce.as_slice())
        .fetch_one(&self.db)
        .await
    }

    async fn drive(&self, id: &Id, request: ModelRequest) -> ResultRow<()> {
        if !self.live(id).await? {
            return Ok(());
        }
        let (tx, mut rx) = mpsc::channel(1);
        let producer = produce(self.provider.clone(), request, tx);
        tokio::pin!(producer);
        let mut finished = false;
        let mut seq = 0;
        loop {
            let waiting = tokio::time::sleep(Duration::from_millis(50));
            let frame = tokio::select! {
                _=&mut producer,if !finished=>{finished=true;continue}
                _=waiting=>{if !self.live(id).await?{return Ok(())}continue}
                frame=rx.recv()=>frame
            };
            let Some(Body::Event(bytes)) = frame else {
                return Ok(());
            };
            let Ok(event) = serde_json::from_slice::<ProviderEvent>(&bytes) else {
                return Ok(());
            };
            let done = matches!(event, ProviderEvent::Completed(_));
            if !self.append(id, seq, &bytes, done).await? || done {
                return Ok(());
            }
            seq += 1;
        }
    }

    async fn append(&self, id: &Id, seq: i64, bytes: &[u8], done: bool) -> ResultRow<bool> {
        let digest = frame_digest(id, seq as u64, bytes);
        loop {
            let mut tx = self.db.begin().await?;
            let row=sqlx::query("update agent_provider_streams set produced=produced+1,status=$7
                where scope=$1 and tenant=$2 and provider=$3 and request_id=$4 and writer=$5
                and status='running' and expires>clock_timestamp() and produced=$6 and produced-confirmed<8")
                .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                .bind(id.nonce.as_slice()).bind(seq).bind(if done {"finished"}else{"running"})
                .execute(&mut *tx).await?;
            if row.rows_affected() == 0 {
                tx.rollback().await?;
                if !self.live(id).await? {
                    return Ok(false);
                }
                sleep(Duration::from_millis(20)).await;
                continue;
            }
            sqlx::query("insert into agent_provider_frames(scope,tenant,provider,request_id,seq,body,digest)
                values($1,$2,$3,$4,$5,$6,$7)")
                .bind(&self.scope).bind(&id.tenant).bind(&id.provider).bind(&id.request)
                .bind(seq).bind(bytes).bind(digest.as_slice()).execute(&mut *tx).await?;
            tx.commit().await?;
            return Ok(true);
        }
    }
}
