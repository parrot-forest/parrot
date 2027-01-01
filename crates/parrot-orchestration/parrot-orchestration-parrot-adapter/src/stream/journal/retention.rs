use super::*;
use parrot_orchestration_runtime::EventRetention;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

/// Host policy for normal completed streams. Include every consumer that
/// needs lossless replay. Late subscribers may see a Gap. Keep at least the
/// terminal frame. Do not change membership or the window after trimming.
#[derive(Debug, Clone)]
pub struct ActorStreamRetention {
    consumers: BTreeSet<String>,
    keep: usize,
    batch: usize,
}

impl ActorStreamRetention {
    pub fn new(consumers: &[&str], keep: usize, batch: usize) -> Result<Self, DurableError> {
        if !(1..=256).contains(&consumers.len()) || keep == 0 || !(1..=256).contains(&batch) {
            return Err(DurableError::Conflict);
        }
        let mut members = BTreeSet::new();
        for name in consumers {
            validate_consumer(name)?;
            if !members.insert((*name).to_owned()) {
                return Err(DurableError::Conflict);
            }
        }
        Ok(Self {
            consumers: members,
            keep,
            batch,
        })
    }
}

impl ActorStreamJournal {
    /// Run on the host's executor after admission. Stop once the sealed log
    /// fits the window. Dropping this future may leave one commit unconfirmed:
    /// restarting it reads the stored floor before making another decision.
    pub async fn run_retention(
        &self,
        id: &ActorStreamId,
        policy: &ActorStreamRetention,
        interval: std::time::Duration,
        cancellation: &CancellationHandle,
    ) -> Result<(), DurableError> {
        if interval.is_zero() || tokio::time::Instant::now().checked_add(interval).is_none() {
            return Err(DurableError::Conflict);
        }
        loop {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            self.maintain_retention(id, policy).await?;
            let progress = self.progress(id).await?;
            if progress.summary.is_some() {
                let first = self
                    .store
                    .retention(&stream_key(id))
                    .await?
                    .map_or(0, |v| v.first);
                let total =
                    usize::try_from(progress.next_sequence).map_err(|_| DurableError::Conflict)?;
                if total.checked_sub(first).ok_or(DurableError::Conflict)? <= policy.keep {
                    return Ok(());
                }
            }
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = tokio::time::sleep(interval) => {}
            }
        }
    }

    /// Invoke from the host maintenance loop. Returns frames reclaimed in one
    /// bounded pass. No cursor means zero acknowledgements. Recovery receipts
    /// that require full-history verification are never eligible.
    pub async fn maintain_retention(
        &self,
        id: &ActorStreamId,
        policy: &ActorStreamRetention,
    ) -> Result<usize, DurableError> {
        let key = stream_key(id);
        let checkpoint = self.load(id, &key).await?.ok_or(DurableError::Conflict)?;
        if !checkpoint.completed {
            return Ok(0);
        }
        let total = usize::try_from(checkpoint.checkpoint_version - 1)
            .map_err(|_| DurableError::Conflict)?;
        if total == 0 {
            return Err(DurableError::Conflict);
        }
        let bytes = serde_json::to_vec(&(
            "actor-stream-retention-v1",
            id,
            &policy.consumers,
            policy.keep,
        ))
        .map_err(|_| DurableError::Conflict)?;
        let binding = Sha256::digest(bytes).into();
        let expected = self
            .store
            .retention(&key)
            .await?
            .unwrap_or(EventRetention { first: 0, binding });
        if expected.binding != binding || expected.first >= total {
            return Err(DurableError::Conflict);
        }
        // Each validated cursor advances monotonically, so mixed observations
        // can only underestimate the minimum. The producer is already sealed.
        let mut end = total.saturating_sub(policy.keep);
        for name in &policy.consumers {
            let cursor = self.load(id, &key_for(id, name)?).await?;
            let next = cursor.as_ref().map_or(0, |c| c.checkpoint_version);
            let next = usize::try_from(next).map_err(|_| DurableError::Conflict)?;
            let summary = cursor.and_then(|c| c.output);
            if next > total
                || next < expected.first
                || (next == total && summary != checkpoint.output)
                || (next < total && summary.is_some())
            {
                return Err(DurableError::Conflict);
            }
            end = end.min(next);
        }
        let count = end
            .checked_sub(expected.first)
            .ok_or(DurableError::Conflict)?
            .min(policy.batch);
        if count == 0 {
            return Ok(0);
        }
        let position = EventCursor {
            run_id: key.clone(),
            offset: expected.first,
        };
        let page = self.store.read_from(&key, Some(&position), count).await?;
        if page.events.len() != count
            || page.next
                != Some(EventCursor {
                    run_id: key.clone(),
                    offset: expected.first + count,
                })
        {
            return Err(DurableError::Conflict);
        }
        for (sequence, record) in (expected.first..).zip(&page.events) {
            let payload = record.payload.as_ref().ok_or(DurableError::Conflict)?;
            if *record != event(&key, sequence as u64, payload.clone(), false) {
                return Err(DurableError::Conflict);
            }
        }
        self.store
            .trim_completed_prefix(&checkpoint, expected, total, &page.events)
            .await?;
        Ok(count)
    }
}
