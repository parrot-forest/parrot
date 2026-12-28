//! Immutable fact snapshots and the input bound to each signed selection.
use super::*;
use parrot_decision_core::{
    DecisionCacheKey, DecisionError, DecisionInput, DecisionResult, FactSnapshot,
};

pub(super) enum FactMode<'a> {
    Unbound,
    Admit(&'a DecisionInput, &'a FactSnapshot),
    Recover,
}

pub(super) struct Data {
    input: DecisionInput,
    snapshot: FactSnapshot,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundSelection {
    format: u32,
    event: DecisionPolicySelected,
    input: DecisionInput,
    snapshot_id: String,
    snapshot_digest: String,
    binding: [u8; 32],
}

/// A recovered decision never queries a live provider. Inputs are the exact
/// values projected by the application, not a merge of arbitrary fact fields.
pub struct PinnedDecision {
    pub(super) pinned: PinnedPolicy,
    pub(super) data: Data,
}
impl PinnedDecision {
    pub fn event(&self) -> &DecisionPolicySelected {
        &self.pinned.event
    }
    pub fn input(&self) -> &DecisionInput {
        &self.data.input
    }
    pub fn snapshot(&self) -> &FactSnapshot {
        &self.data.snapshot
    }
    pub fn evaluate(&self) -> std::result::Result<DecisionResult, DecisionError> {
        self.pinned.policy.evaluate(&self.data.input.value)
    }
    pub fn cache_key(&self) -> std::result::Result<DecisionCacheKey, DecisionError> {
        self.pinned
            .executor()
            .cache_key(self.input(), Some(self.snapshot()))
    }
}

impl PostgresPolicyStore {
    /// Atomically pin policy, input and snapshot. Retrying with a different
    /// context, source, timestamp or value fails even if routing is unchanged.
    pub async fn admit_with_facts(
        &self,
        run: &str,
        input: &DecisionInput,
        snapshot: &FactSnapshot,
    ) -> Result<PinnedDecision> {
        let (pinned, data) = self
            .resolve(run, true, FactMode::Admit(input, snapshot))
            .await?;
        Ok(PinnedDecision {
            pinned,
            data: data.ok_or(Invalid)?,
        })
    }

    /// Load an existing binding under the current kill switch and trusted keys.
    pub async fn recover_with_facts(&self, run: &str) -> Result<PinnedDecision> {
        let (pinned, data) = self.resolve(run, false, FactMode::Recover).await?;
        Ok(PinnedDecision {
            pinned,
            data: data.ok_or(Invalid)?,
        })
    }

    async fn read_snapshot(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
    ) -> Result<Option<FactSnapshot>> {
        if !valid(id) {
            return Err(Invalid);
        }
        let row: Option<(String, Vec<u8>)> = sqlx::query_as(
            "select digest,body from decision_fact_snapshots
            where tenant=$1 and application=$2 and snapshot_id=$3",
        )
        .bind(&self.tenant)
        .bind(&self.application)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((digest, body)) = row else {
            return Ok(None);
        };
        let snapshot: FactSnapshot = serde_json::from_slice(&body).map_err(|_| Invalid)?;
        if snapshot.snapshot_id != id
            || snapshot.tenant_id != self.tenant
            || snapshot.digest != digest
            || encode(&snapshot)? != body
        {
            return Err(Invalid);
        }
        snapshot.validate().map_err(|_| Invalid)?;
        Ok(Some(snapshot))
    }

    pub async fn fact_snapshot(&self, id: &str) -> Result<Option<FactSnapshot>> {
        let mut tx = self.begin().await?;
        let value = self.read_snapshot(&mut tx, id).await?;
        tx.commit().await?;
        Ok(value)
    }

    async fn insert_snapshot(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        snapshot: &FactSnapshot,
    ) -> Result<()> {
        if snapshot.tenant_id != self.tenant || !valid(&snapshot.snapshot_id) {
            return Err(Invalid);
        }
        snapshot.validate().map_err(|_| Invalid)?;
        let bytes = encode(snapshot)?;
        sqlx::query(
            "insert into decision_fact_snapshots(tenant,application,snapshot_id,digest,body)
            values($1,$2,$3,$4,$5) on conflict do nothing",
        )
        .bind(&self.tenant)
        .bind(&self.application)
        .bind(&snapshot.snapshot_id)
        .bind(&snapshot.digest)
        .bind(bytes)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub(super) async fn bind_facts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        pinned: &PinnedPolicy,
        mode: FactMode<'_>,
        saved: Option<&[u8]>,
    ) -> Result<(Vec<u8>, Option<Data>)> {
        let event = &pinned.event;
        let (input, id, digest) = match mode {
            FactMode::Unbound => return Ok((encode(event)?, None)),
            FactMode::Admit(input, snapshot) => {
                if snapshot.tenant_id != self.tenant
                    || snapshot
                        .facts
                        .values()
                        .any(|v| v.validate(Default::default()).is_err())
                {
                    return Err(Invalid);
                }
                if saved.is_none() {
                    self.insert_snapshot(tx, snapshot).await?;
                } else {
                    snapshot.validate().map_err(|_| Invalid)?;
                }
                (
                    input.clone(),
                    snapshot.snapshot_id.clone(),
                    snapshot.digest.clone(),
                )
            }
            FactMode::Recover => {
                let binding: BoundSelection =
                    serde_json::from_slice(saved.ok_or(Missing)?).map_err(|_| Invalid)?;
                (binding.input, binding.snapshot_id, binding.snapshot_digest)
            }
        };
        let snapshot = self.read_snapshot(tx, &id).await?.ok_or(Invalid)?;
        if snapshot.digest != digest {
            return Err(Conflict);
        }
        if input.context.tenant_id != self.tenant
            || snapshot.logical_time > input.context.logical_time
        {
            return Err(Invalid);
        }
        pinned
            .executor()
            .cache_key(&input, Some(&snapshot))
            .map_err(|_| Invalid)?;
        let binding = hash(&encode(&(
            "decision-facts-v1",
            event,
            &input,
            &id,
            &digest,
        ))?);
        let body = encode(&BoundSelection {
            format: 1,
            event: event.clone(),
            input: input.clone(),
            snapshot_id: id,
            snapshot_digest: digest,
            binding,
        })?;
        Ok((body, Some(Data { input, snapshot })))
    }
}
