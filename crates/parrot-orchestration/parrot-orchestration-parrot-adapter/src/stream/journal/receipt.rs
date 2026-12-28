//! Offline finalization of a reserved stream. The authenticated business
//! ledger owns the decision. A partial frame log never implies success.
use super::*;
use parrot_orchestration_runtime::ResolutionStop;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The authoritative business result after the last non-terminal frame.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ActorStreamOutcome {
    Completed(Value),
    Cancelled,
    Failed { code: String },
}

/// Producer-side running commitment to the exact ordered data frames.
#[derive(Clone)]
pub struct ActorStreamManifest {
    count: u64,
    digest: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seal {
    frames: u64,
    reference: String,
    digest: [u8; 32],
    stop: Option<Stop>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Stop {
    Cancelled,
    Failed(String),
}

/// Persist this in the same transaction as the business decision. The
/// digest detects mismatches. Callers must authenticate the ledger separately.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActorStreamReceipt {
    seal: Seal,
    summary: Option<Value>,
}

fn hash(value: &impl Serialize) -> Result<[u8; 32], DurableError> {
    Ok(Sha256::digest(serde_json::to_vec(value).map_err(|_| DurableError::Conflict)?).into())
}

impl ActorStreamManifest {
    pub fn new(id: &ActorStreamId) -> Result<Self, DurableError> {
        if id.tenant_id.trim().is_empty()
            || id.application_id.trim().is_empty()
            || id.operation_id.trim().is_empty()
            || id.attempt == 0
        {
            return Err(DurableError::Conflict);
        }
        Ok(Self {
            count: 0,
            digest: hash(&("actor-stream-receipt-v1", id))?,
        })
    }

    /// Call once per data chunk in emission order. Exclude the final summary.
    pub fn record(&mut self, chunk: &Value) -> Result<(), DurableError> {
        if self.count >= i64::MAX as u64 - 2 {
            return Err(DurableError::Conflict);
        }
        chunk
            .validate(Default::default())
            .map_err(|_| DurableError::Conflict)?;
        self.digest = hash(&(self.digest, self.count, chunk))?;
        self.count += 1;
        Ok(())
    }

    pub fn receipt(
        self,
        reference: impl Into<String>,
        outcome: ActorStreamOutcome,
    ) -> Result<ActorStreamReceipt, DurableError> {
        let reference = reference.into();
        if reference.trim().is_empty()
            || reference.len() > 256
            || reference.chars().any(char::is_control)
        {
            return Err(DurableError::Conflict);
        }
        let (summary, stop) = match outcome {
            ActorStreamOutcome::Completed(value) => {
                value
                    .validate(Default::default())
                    .map_err(|_| DurableError::Conflict)?;
                (Some(value), None)
            }
            ActorStreamOutcome::Failed { code } => {
                if code.is_empty()
                    || code.len() > 64
                    || !code
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
                {
                    return Err(DurableError::Conflict);
                }
                (None, Some(Stop::Failed(code)))
            }
            ActorStreamOutcome::Cancelled => (None, Some(Stop::Cancelled)),
        };
        let digest = hash(&(self.digest, self.count, &reference, &summary, &stop))?;
        Ok(ActorStreamReceipt {
            seal: Seal {
                frames: self.count,
                reference,
                digest,
                stop,
            },
            summary,
        })
    }
}

impl ActorStreamReceipt {
    pub fn reference(&self) -> &str {
        &self.seal.reference
    }

    fn outcome(&self) -> Result<ActorStreamOutcome, DurableError> {
        match (&self.seal.stop, &self.summary) {
            (None, Some(value)) => Ok(ActorStreamOutcome::Completed(value.clone())),
            (Some(Stop::Cancelled), None) => Ok(ActorStreamOutcome::Cancelled),
            (Some(Stop::Failed(code)), None) => {
                Ok(ActorStreamOutcome::Failed { code: code.clone() })
            }
            _ => Err(DurableError::Conflict),
        }
    }

    fn terminal(
        &self,
        id: &ActorStreamId,
    ) -> Result<(RunCheckpoint, OrchestrationEvent), DurableError> {
        let key = stream_key(id);
        let index = self.seal.frames;
        let version = index
            .checked_add(2)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(DurableError::Conflict)?;
        let mut row = snapshot(id, &key, version, self.summary.clone());
        row.flow_version = 2;
        // The journal record is final even when the operation did not succeed.
        row.input = Some(Value::Bytes(
            serde_json::to_vec(&self.seal).map_err(|_| DurableError::Conflict)?,
        ));
        row.completed = true;
        row.status = CheckpointStatus::Completed;
        let mut last = event(
            &key,
            index,
            self.summary
                .clone()
                .unwrap_or_else(|| Value::Bytes(self.seal.digest.to_vec())),
            true,
        );
        last.kind = match self.seal.stop {
            None => EventKind::NodeCompleted,
            Some(Stop::Cancelled) => EventKind::RunCancelled,
            Some(Stop::Failed(_)) => EventKind::NodeFailed,
        };
        Ok((row, last))
    }
}

pub(super) enum Producer {
    Frames(ActorStreamProgress),
    Stopped(ResolutionStop),
}

#[cfg(test)]
mod tests;

impl ActorStreamJournal {
    // Verify bounded pages against the producer's declaration, including
    // already acknowledged data. Never infer a missing prefix from its length.
    async fn verify_prefix(
        &self,
        id: &ActorStreamId,
        receipt: &ActorStreamReceipt,
        last: Option<OrchestrationEvent>,
    ) -> Result<(), DurableError> {
        let mut manifest = ActorStreamManifest::new(id)?;
        let key = stream_key(id);
        let total = receipt
            .seal
            .frames
            .checked_add(u64::from(last.is_some()))
            .ok_or(DurableError::Conflict)?;
        let mut offset = 0u64;
        loop {
            let limit = (total - offset).clamp(1, 64) as usize;
            let cursor = EventCursor {
                run_id: key.clone(),
                offset: offset.try_into().map_err(|_| DurableError::Conflict)?,
            };
            let page = self.store.read_from(&key, Some(&cursor), limit).await?;
            if page.events.len() as u64 != (total - offset).min(64) {
                return Err(DurableError::Conflict);
            }
            for record in page.events {
                if offset == receipt.seal.frames {
                    if last.as_ref() != Some(&record) {
                        return Err(DurableError::Conflict);
                    }
                } else {
                    let value = record.payload.as_ref().ok_or(DurableError::Conflict)?;
                    if record != event(&key, offset, value.clone(), false) {
                        return Err(DurableError::Conflict);
                    }
                    manifest.record(value)?;
                }
                offset += 1;
            }
            if offset == total {
                if page.next.is_some() {
                    return Err(DurableError::Conflict);
                }
                break;
            }
            if page
                .next
                .as_ref()
                .is_none_or(|c| c.run_id != key || c.offset as u64 != offset)
            {
                return Err(DurableError::Conflict);
            }
        }
        if manifest.receipt(receipt.reference(), receipt.outcome()?)? != *receipt {
            return Err(DurableError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn producer(
        &self,
        id: &ActorStreamId,
    ) -> Result<Option<Producer>, DurableError> {
        let key = stream_key(id);
        let Some(row) = self.store.load(&key).await? else {
            return Ok(None);
        };
        if let Some(input) = &row.input {
            let Value::Bytes(bytes) = input else {
                return Err(DurableError::Conflict);
            };
            if bytes.len() > 4096 {
                return Err(DurableError::Conflict);
            }
            let seal: Seal = serde_json::from_slice(bytes).map_err(|_| DurableError::Conflict)?;
            let receipt = ActorStreamReceipt {
                seal,
                summary: row.output.clone(),
            };
            let (expected, last) = receipt.terminal(id)?;
            if expected != row {
                return Err(DurableError::Conflict);
            }
            self.verify_prefix(id, &receipt, Some(last)).await?;
            if let Some(stop) = receipt.seal.stop {
                return Ok(Some(Producer::Stopped(match stop {
                    Stop::Cancelled => ResolutionStop::Cancelled,
                    Stop::Failed(code) => ResolutionStop::Failed(code),
                })));
            }
        } else if row != snapshot(id, &key, row.checkpoint_version, row.output.clone()) {
            return Err(DurableError::Conflict);
        }
        let next_sequence = row
            .checkpoint_version
            .checked_sub(1)
            .ok_or(DurableError::Conflict)?;
        if row.completed && next_sequence == 0 {
            return Err(DurableError::Conflict);
        }
        Ok(Some(Producer::Frames(ActorStreamProgress {
            next_sequence,
            summary: row.output,
        })))
    }

    pub(super) async fn reconcile(
        &self,
        id: &ActorStreamId,
        receipt: &ActorStreamReceipt,
    ) -> Result<(), DurableError> {
        let (checkpoint, last) = receipt.terminal(id)?;
        let key = &checkpoint.run_id;
        let current = self.store.load(key).await?.ok_or(DurableError::Conflict)?;
        if current == checkpoint {
            return self.verify_prefix(id, receipt, Some(last)).await;
        }
        let version = checkpoint.checkpoint_version;
        if current != snapshot(id, key, version - 1, None) {
            return Err(DurableError::Conflict);
        }
        // A second recovery can commit between the checkpoint and event reads.
        // Accept it only when both the exact record and its history agree.
        if let Err(error) = self.verify_prefix(id, receipt, None).await {
            if self.store.load(key).await?.as_ref() != Some(&checkpoint) {
                return Err(error);
            }
            return self.verify_prefix(id, receipt, Some(last)).await;
        }
        let result = self
            .store
            .commit(DurableCommitRequest {
                checkpoint: checkpoint.clone(),
                expected_checkpoint_version: version - 1,
                expected_event_sequence: receipt.seal.frames,
                events: vec![last.clone()],
                effects: vec![],
                fencing_token: version,
            })
            .await;
        if let Err(error) = result {
            if self.store.load(key).await?.as_ref() != Some(&checkpoint) {
                return Err(error);
            }
            self.verify_prefix(id, receipt, Some(last)).await?;
        }
        Ok(())
    }
}
