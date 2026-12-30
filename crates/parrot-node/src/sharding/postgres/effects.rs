// SPDX-License-Identifier: AGPL-3.0-only
use super::{routed, Claim, Error, Operations, PgTransaction, Row, Status, Uuid};

pub struct Effect<'a> {
    pub id: Uuid,
    pub target: &'a str,
    pub payload: &'a [u8],
}
pub struct EffectBatch<'a> {
    pub items: &'a [Effect<'a>],
    pub max_items: i32,
    pub max_bytes: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Dispatch {
    EmptyOrBusy,
    Send {
        id: Uuid,
        epoch: i64,
        target: String,
        payload: Vec<u8>,
        valid_until_ms: i64,
    },
    Unknown {
        id: Uuid,
        epoch: i64,
    },
    Expired,
    Partial,
}

impl Operations<'_> {
    /// Persist the ordered intents and snapshot instead of calling complete.
    pub async fn stage_effects(
        &self,
        tx: &mut PgTransaction<'_>,
        claim: &Claim,
        snapshot: &[u8],
        batch: EffectBatch<'_>,
    ) -> Result<i64, Error> {
        if claim.binding != self.binding() {
            return Err(Error::Protocol(
                "shard claim belongs to another activation or scope".into(),
            ));
        }
        let cost = batch.items.iter().try_fold(0usize, |n, item| {
            n.checked_add(item.target.len())?
                .checked_add(item.payload.len())
        });
        if batch.items.is_empty()
            || batch.max_items <= 0
            || batch.items.len() > batch.max_items as usize
            || cost
                .and_then(|n| i64::try_from(n).ok())
                .is_none_or(|n| n > batch.max_bytes)
        {
            return Err(Error::Protocol("outbox batch exceeds host budget".into()));
        }
        let ids: Vec<_> = batch.items.iter().map(|v| v.id.to_string()).collect();
        let targets: Vec<_> = batch.items.iter().map(|v| v.target).collect();
        let payloads: Vec<_> = batch.items.iter().map(|v| v.payload).collect();
        self.query(routed!(
            "stage_effects",
            "$11,$12,$13,$14,ARRAY(
            SELECT ROW(i::uuid,t,b)::parrot_shard.effect_input
              FROM unnest($15::text[],$16::text[],$17::bytea[]) WITH ORDINALITY AS a(i,t,b,n)
              ORDER BY n),$18,$19"
        ))
        .bind(claim.sequence)
        .bind(claim.epoch)
        .bind(claim.revision)
        .bind(snapshot)
        .bind(ids)
        .bind(targets)
        .bind(payloads)
        .bind(batch.max_items)
        .bind(batch.max_bytes)
        .fetch_one(&mut **tx)
        .await?
        .try_get(0)
    }

    /// Only Send allows dispatch, after commit and a fresh authorization check.
    pub async fn claim_effect(
        &self,
        tx: &mut PgTransaction<'_>,
        lease_ms: i32,
    ) -> Result<Dispatch, Error> {
        let Some(row)=self.query("SELECT id::text,epoch,outcome,destination,body,
            floor(extract(epoch from valid_until)*1000)::bigint AS valid_until_ms
            FROM parrot_shard.claim_effect(ROW($1,$2,$3,$4,$5,$6,$7,$8,$9::text::uuid)::parrot_shard.route_proof,$10,$11)")
            .bind(lease_ms).fetch_optional(&mut **tx).await? else {return Ok(Dispatch::EmptyOrBusy)};
        let id = Uuid::parse_str(row.try_get("id")?).map_err(|e| Error::Decode(e.into()))?;
        let epoch = row.try_get("epoch")?;
        match row.try_get("outcome")? {
            "Sending" => Ok(Dispatch::Send {
                id,
                epoch,
                target: row.try_get("destination")?,
                payload: row.try_get("body")?,
                valid_until_ms: row.try_get("valid_until_ms")?,
            }),
            "Unknown" => Ok(Dispatch::Unknown { id, epoch }),
            "Expired" => Ok(Dispatch::Expired),
            "Partial" => Ok(Dispatch::Partial),
            _ => Err(Error::Protocol("unexpected dispatch status".into())),
        }
    }
    pub async fn ack_effect(
        &self,
        tx: &mut PgTransaction<'_>,
        id: Uuid,
        epoch: i64,
        receipt: &[u8],
    ) -> Result<Status, Error> {
        let row = self
            .query(routed!("ack_effect", "$11::text::uuid,$12,$13"))
            .bind(id.to_string())
            .bind(epoch)
            .bind(receipt)
            .fetch_one(&mut **tx)
            .await?;
        Status::parse(row.try_get(0)?)
    }
    /// Use a separate authorized reconciliation role with verified evidence.
    pub async fn reconcile_effect(
        &self,
        tx: &mut PgTransaction<'_>,
        id: Uuid,
        epoch: i64,
        proof: &[u8],
    ) -> Result<Status, Error> {
        let row = self
            .query(routed!("reconcile_effect", "$11::text::uuid,$12,$13"))
            .bind(id.to_string())
            .bind(epoch)
            .bind(proof)
            .fetch_one(&mut **tx)
            .await?;
        Status::parse(row.try_get(0)?)
    }
}
