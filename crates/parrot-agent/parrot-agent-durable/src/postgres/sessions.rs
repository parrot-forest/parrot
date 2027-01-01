use super::*;
use crate::session::{
    binding, replay, valid, SessionChange, SessionCommit, SessionCursor, SessionState, SessionStore,
};

type Record = (i64, i64, Vec<u8>);

fn cursor(revision: i64, generation: i64) -> Result<SessionCursor, StoreError> {
    if generation <= 0 || generation > revision {
        return Err(invalid());
    }
    Ok(SessionCursor {
        revision: revision as u64,
        generation: generation as u64,
    })
}

pub(super) fn read(
    id: &str,
    (revision, generation, bytes): Record,
) -> Result<SessionState, StoreError> {
    SessionState::decode(id, cursor(revision, generation)?, &bytes)
}

#[async_trait]
impl SessionStore for PostgresAgentStore {
    async fn load_session(&self, id: &str) -> Result<Option<SessionState>, StoreError> {
        valid(id)?;
        sqlx::query_as::<_, Record>(
            "select revision,generation,document from parrot_agent_sessions
             where application_id=$1 and runtime_id=$2 and tenant_id=$3 and session_id=$4",
        )
        .bind(&self.application)
        .bind(&self.runtime)
        .bind(&self.tenant)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .map(|row| read(id, row))
        .transpose()
    }

    async fn commit_session(
        &self,
        id: &str,
        writer: &str,
        operation: &str,
        expected: SessionCursor,
        change: &SessionChange,
    ) -> Result<SessionCommit, StoreError> {
        let digest = binding(id, writer, operation, expected, change)?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        // INSERT arbitrates competing creators. Every other transition holds
        // the same session row until the state and its receipt both commit.
        let mut inserted = None;
        if matches!(change, SessionChange::Create) {
            let first = SessionState::advance(None, id, writer, operation, expected, change)?;
            let result = sqlx::query(
                "insert into parrot_agent_sessions
                 (application_id,runtime_id,tenant_id,session_id,revision,generation,document)
                 values ($1,$2,$3,$4,1,1,$5) on conflict do nothing",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(id)
            .bind(first.encode()?)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if result.rows_affected() == 1 {
                inserted = Some(first.cursor);
            }
        }
        let next = if let Some(created) = inserted {
            created
        } else {
            let row = sqlx::query_as::<_, Record>(
                "select revision,generation,document from parrot_agent_sessions
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and session_id=$4 for update",
            )
            .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id)
            .fetch_optional(&mut *tx).await.map_err(db_error)?
            .ok_or_else(|| StoreError::NotFound(id.into()))?;
            let state = read(id, row)?;
            if let Some((rev, generation, saved)) = sqlx::query_as::<_, Record>(
                "select revision,generation,binding from parrot_agent_session_receipts
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and session_id=$4 and operation_id=$5",
            )
            .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id)
            .bind(operation).fetch_optional(&mut *tx).await.map_err(db_error)? {
                let recorded = cursor(rev, generation)?;
                if recorded.revision > state.cursor.revision || recorded.generation > state.cursor.generation {
                    return Err(invalid());
                }
                return replay(&saved, &digest, recorded);
            }
            let state =
                SessionState::advance(Some(state), id, writer, operation, expected, change)?;
            let result = sqlx::query(
                "update parrot_agent_sessions set revision=$5,generation=$6,document=$7
                 where application_id=$1 and runtime_id=$2 and tenant_id=$3 and session_id=$4
                 and revision=$8 and generation=$9",
            )
            .bind(&self.application)
            .bind(&self.runtime)
            .bind(&self.tenant)
            .bind(id)
            .bind(state.cursor.revision as i64)
            .bind(state.cursor.generation as i64)
            .bind(state.encode()?)
            .bind(expected.revision as i64)
            .bind(expected.generation as i64)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if result.rows_affected() != 1 {
                return Err(invalid());
            }
            state.cursor
        };
        sqlx::query(
            "insert into parrot_agent_session_receipts
             (application_id,runtime_id,tenant_id,session_id,operation_id,binding,revision,generation)
             values ($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(&self.application).bind(&self.runtime).bind(&self.tenant).bind(id)
        .bind(operation).bind(digest.as_slice()).bind(next.revision as i64).bind(next.generation as i64)
        .execute(&mut *tx).await.map_err(db_error)?;
        finish(tx, operation).await?;
        Ok(SessionCommit::Applied(next))
    }
}
