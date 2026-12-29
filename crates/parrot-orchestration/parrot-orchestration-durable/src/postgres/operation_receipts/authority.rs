//! Tenant-wide key revisions. Writers take the run lock before the authority
//! lock. A rotation takes the authority lock alone and never waits for a run.
use super::*;

type Tx<'a> = Transaction<'a, Postgres>;
type Head = (u64, Option<ExternalReceiptKeys>);
#[derive(Clone, Copy)]
pub(in crate::postgres) struct Validity {
    issued: u64,
    expires: u64,
}

async fn head(tx: &mut Tx<'_>, ns: &DurableNamespace, write: bool) -> Result<Head, DurableError> {
    let sql = if write {
        "select pg_advisory_xact_lock(hashtextextended($1,56))"
    } else {
        "select pg_advisory_xact_lock_shared(hashtextextended($1,56))"
    };
    let scope = serde_json::to_string(&(&ns.application_id, &ns.runtime_id, &ns.tenant_id))
        .map_err(json_error)?;
    sqlx::query(sql)
        .bind(scope)
        .execute(&mut **tx)
        .await
        .map_err(sql_error)?;
    let row = sqlx::query(
        "select revision,public_keys from orchestration_operation_authorities
        where application_id=$1 and runtime_id=$2 and tenant_id=$3 order by revision desc limit 1",
    )
    .bind(&ns.application_id)
    .bind(&ns.runtime_id)
    .bind(&ns.tenant_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(sql_error)?;
    let Some(row) = row else { return Ok((0, None)) };
    let keys: Option<serde_json::Value> = row.try_get("public_keys").map_err(sql_error)?;
    Ok((
        db_u64(
            row.try_get("revision").map_err(sql_error)?,
            "authority revision",
        )?,
        keys.map(serde_json::from_value)
            .transpose()
            .map_err(json_error)?,
    ))
}

impl PostgresOperationReceipts {
    /// Append a new tenant-wide authority revision. None revokes both roles.
    /// Grant INSERT only to the authority administrator, never to workers.
    pub async fn revise_authority(
        db: &PostgresAtomicDurableStore,
        expected: u64,
        keys: Option<ExternalReceiptKeys>,
    ) -> Result<u64, DurableError> {
        let ns = &db.namespace;
        if ![&ns.application_id, &ns.runtime_id, &ns.tenant_id]
            .iter()
            .all(|v| identifier(v))
        {
            return Err(DurableError::Conflict);
        }
        if let Some(keys) = keys {
            Self::new(db.clone(), keys)?;
        }
        let next = i64::try_from(expected)
            .ok()
            .and_then(|i| i.checked_add(1))
            .ok_or(DurableError::Conflict)?;
        let mut tx = db.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        if head(&mut tx, ns, true).await?.0 != expected {
            return Err(DurableError::Conflict);
        }
        sqlx::query(
            "insert into orchestration_operation_authorities
            (application_id,runtime_id,tenant_id,revision,public_keys) values($1,$2,$3,$4,$5)",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(next)
        .bind(
            keys.map(serde_json::to_value)
                .transpose()
                .map_err(json_error)?,
        )
        .execute(&mut *tx)
        .await
        .map_err(sql_error)?;
        db.finish_write(tx, "receipt-authority", &ns.tenant_id, next as u64)
            .await?;
        Ok(next as u64)
    }

    /// Zero denotes the legacy local mode. A positive revision with no
    /// keys denotes suspension, including for clients with locally pinned keys.
    pub async fn authority(db: &PostgresAtomicDurableStore) -> Result<Head, DurableError> {
        let mut tx = db.pool.begin().await.map_err(sql_error)?;
        sqlx::query("set transaction isolation level read committed")
            .execute(&mut *tx)
            .await
            .map_err(sql_error)?;
        let current = head(&mut tx, &db.namespace, false).await?;
        tx.commit().await.map_err(sql_error)?;
        Ok(current)
    }

    /// Bind this worker to exactly one revision. Recreate it after rotation.
    pub async fn managed(db: PostgresAtomicDurableStore) -> Result<Self, DurableError> {
        let (revision, keys) = Self::authority(&db).await?;
        let mut ledger = Self::new(db, keys.ok_or(DurableError::Fenced)?)?;
        ledger.revision = revision;
        Ok(ledger)
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub(super) async fn require_current(&self, tx: &mut Tx<'_>) -> Result<(), DurableError> {
        let (revision, keys) = head(tx, &self.db.namespace, false).await?;
        if revision != self.revision || (revision > 0 && keys != Some(self.keys)) {
            return Err(DurableError::Fenced);
        }
        Ok(())
    }
}

impl PostgresAtomicDurableStore {
    /// Match only outstanding reservations that this checkpoint consumes.
    /// Proofs for active siblings must not block a different step's settlement.
    pub(in crate::postgres) async fn settlement_expiry(
        &self,
        tx: &mut Tx<'_>,
        next: &RunCheckpoint,
    ) -> Result<Option<Validity>, DurableError> {
        let ns = &self.namespace;
        // Recheck under the run lock before advancing or deleting the attempt
        // rows. A prior reader may have inspected a different snapshot.
        let conflict: bool = sqlx::query_scalar(concat!(
            "select exists(select from (",
            include_str!("../../../sql/receipt_conflicts.sql"),
            ") conflicts where application_id=$1 and runtime_id=$2 and tenant_id=$3 and run_id=$4)",
        ))
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&next.run_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(sql_error)?;
        if conflict {
            return Err(DurableError::Conflict);
        }
        let rows = sqlx::query(
            "select o.step_id,o.attempt,o.operation_id,o.result,o.charge,a as active
          from orchestration_operation_receipts o
          join orchestration_runs r using(application_id,runtime_id,tenant_id,run_id)
          cross join lateral jsonb_array_elements(r.checkpoint->'active_nodes') a
          where o.application_id=$1 and o.runtime_id=$2 and o.tenant_id=$3 and o.run_id=$4
            and o.step_id=a#>>'{context,step_id}' and o.attempt::text=a#>>'{context,attempt}'
            and r.checkpoint->'admission'->'operations'->o.step_id ? 'reservation'",
        )
        .bind(&ns.application_id)
        .bind(&ns.runtime_id)
        .bind(&ns.tenant_id)
        .bind(&next.run_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(sql_error)?;
        if rows.is_empty() {
            return Ok(None);
        }
        let (revision, keys) = head(tx, ns, false).await?;
        let mut window: Option<Validity> = None;
        for row in rows {
            let step: String = row.try_get("step_id").map_err(sql_error)?;
            let attempt: i64 = row.try_get("attempt").map_err(sql_error)?;
            if next
                .admission
                .as_ref()
                .and_then(|a| a.operations.get(&step))
                .and_then(|b| b.reserved_usage())
                .is_some()
                && next
                    .active_nodes
                    .iter()
                    .any(|n| n.context.step_id == step && i64::from(n.context.attempt) == attempt)
            {
                continue;
            }
            let active: parrot_orchestration_runtime::ActiveNode =
                serde_json::from_value(row.try_get("active").map_err(sql_error)?)
                    .map_err(json_error)?;
            let operation: String = row.try_get("operation_id").map_err(sql_error)?;
            let key = OperationReceiptKey::new(&active.node, &active.context, &operation)?;
            let verifier = if revision == 0 {
                None
            } else {
                let mut ledger = PostgresOperationReceipts::new(
                    self.clone(),
                    keys.ok_or(DurableError::Fenced)?,
                )?;
                ledger.revision = revision;
                Some(ledger)
            };
            let mut transaction = None;
            for (column, charge) in [("result", false), ("charge", true)] {
                let bytes: Option<Vec<u8>> = row.try_get(column).map_err(sql_error)?;
                let proof: SignedOperationFact =
                    serde_json::from_slice(&bytes.ok_or(DurableError::Fenced)?)
                        .map_err(json_error)?;
                let s = &proof.statement;
                if key != s.key
                    || charge != matches!(s.fact, OperationFact::Charge(_))
                    || transaction.as_ref().is_some_and(|v| v != &s.transaction)
                {
                    return Err(DurableError::Conflict);
                }
                if let Some(v) = &verifier {
                    v.verify(&key, &proof, charge)?;
                }
                transaction = Some(s.transaction.clone());
                let valid = window.get_or_insert(Validity {
                    issued: 0,
                    expires: u64::MAX,
                });
                valid.issued = valid.issued.max(s.issued_unix_ms);
                valid.expires = valid.expires.min(s.expires_unix_ms);
            }
        }
        Ok(window)
    }
}

pub(in crate::postgres) fn intersect_validity(
    receipt: Option<Validity>,
    window: Option<std::ops::Range<u64>>,
) -> Option<Validity> {
    let Some(window) = window else { return receipt };
    let mut valid = Validity {
        issued: window.start,
        expires: window.end,
    };
    if let Some(other) = receipt {
        valid.issued = valid.issued.max(other.issued);
        valid.expires = valid.expires.min(other.expires);
    }
    Some(valid)
}

pub(in crate::postgres) async fn check_expiry(
    tx: &mut Tx<'_>,
    expiry: Option<Validity>,
) -> Result<(), DurableError> {
    if let Some(limit) = expiry {
        let now: i64 =
            sqlx::query_scalar("select floor(extract(epoch from clock_timestamp())*1000)::bigint")
                .fetch_one(&mut **tx)
                .await
                .map_err(sql_error)?;
        if !(limit.issued..limit.expires).contains(&db_u64(now, "clock")?) {
            return Err(DurableError::Fenced);
        }
    }
    Ok(())
}
