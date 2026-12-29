use super::*;
use parrot_orchestration_runtime::{InlineRuntime, RecoveryHistory};

pub(in crate::postgres) struct Window {
    runtime: InlineRuntime,
    page_size: usize,
    run: String,
    revision: u64,
    count: usize,
    evidence: Vec<OrchestrationEvent>,
    digest: Sha256,
}

impl Window {
    pub(in crate::postgres) async fn recheck(
        &self,
        store: &PostgresAtomicDurableStore,
        run: &str,
    ) -> Result<Option<RunCheckpoint>, DurableError> {
        let mut fresh = store.clone();
        fresh.window = None;
        let Some((cp, _)) = fresh
            .recovery_view(run, &self.runtime, self.page_size)
            .await?
        else {
            return Ok(None);
        };
        self.verified_len(&cp)?;
        let current = fresh.window.as_ref().ok_or(DurableError::Conflict)?;
        if self.count != current.count
            || self.digest.clone().finalize() != current.digest.clone().finalize()
        {
            return Err(DurableError::Conflict);
        }
        Ok(Some(cp))
    }

    pub(in crate::postgres) fn verified_len(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<usize, DurableError> {
        if cp.run_id != self.run
            || cp.checkpoint_version != self.revision
            || cp.events != self.evidence
        {
            return Err(DurableError::Conflict);
        }
        Ok(self.count)
    }

    fn omitted(&self) -> usize {
        self.count - self.evidence.len()
    }

    pub(super) fn extend(&self, events: &[OrchestrationEvent]) -> Result<History, DurableError> {
        let suffix = events
            .strip_prefix(self.evidence.as_slice())
            .ok_or(DurableError::Conflict)?;
        let mut digest = self.digest.clone();
        append(&mut digest, self.count, suffix)?;
        digest.update(b"]");
        Ok(History {
            count: self
                .count
                .checked_add(suffix.len())
                .ok_or(DurableError::Conflict)?,
            sha256: digest.finalize().into(),
        })
    }
}

fn append(
    digest: &mut Sha256,
    offset: usize,
    events: &[OrchestrationEvent],
) -> Result<(), DurableError> {
    if !events.is_empty() {
        let mut bytes = Vec::new();
        write_events(&mut bytes, events)?;
        if offset > 0 {
            digest.update(b",");
        }
        digest.update(&bytes[1..bytes.len() - 1]);
    }
    Ok(())
}

impl PostgresAtomicDurableStore {
    pub(in crate::postgres) fn relative_offset(&self, count: usize) -> Result<usize, DurableError> {
        count
            .checked_sub(self.window.as_ref().map_or(0, |w| w.omitted()))
            .ok_or(DurableError::Conflict)
    }
    pub(in crate::postgres) fn absolute_count(
        &self,
        cp: &RunCheckpoint,
    ) -> Result<usize, DurableError> {
        cp.events
            .len()
            .checked_add(self.window.as_ref().map_or(0, |w| w.omitted()))
            .ok_or(DurableError::Conflict)
    }

    async fn compact_header(
        &self,
        run: &str,
        page_size: usize,
    ) -> Result<Option<(RunCheckpoint, History)>, DurableError> {
        self.check_run(run)?;
        if self.window.is_some()
            || !(1..=SEGMENT_SIZE).contains(&page_size)
            || self.namespace.run_id != run
        {
            return Err(DurableError::Conflict);
        }
        let Some(row) = self.load_row(run).await? else {
            return Ok(None);
        };
        let (mut cp, reference) = header(self.checkpoint_body(run, &row).await?)?;
        if cp.run_id != run {
            return Err(DurableError::Conflict);
        }
        cp.checkpoint_version = db_u64(
            row.try_get("checkpoint_version").map_err(sql_error)?,
            "checkpoint version",
        )?;
        cp.fencing_token = db_u64(
            row.try_get("fencing_token").map_err(sql_error)?,
            "checkpoint fencing token",
        )?;
        Ok(Some((cp, reference.ok_or(DurableError::Conflict)?)))
    }

    async fn verify_pages(
        &self,
        run: &str,
        page_size: usize,
        reference: &History,
        mut index: Option<&mut RecoveryHistory>,
    ) -> Result<Sha256, DurableError> {
        let mut digest = Sha256::new();
        digest.update(b"[");
        let mut cursor = EventCursor {
            run_id: run.into(),
            offset: 0,
        };
        loop {
            let size = page_size.min(reference.count - cursor.offset);
            let page = self.read_from(run, Some(&cursor), size).await?;
            let end = cursor.offset + size;
            if page.events.len() != size
                || page.next.as_ref().map(|v| v.offset) != (end < reference.count).then_some(end)
            {
                return Err(DurableError::Conflict);
            }
            append(&mut digest, cursor.offset, &page.events)?;
            if let Some(ref mut index) = index {
                for event in page.events {
                    index
                        .push(event)
                        .map_err(|e| DurableError::Store(e.to_string()))?;
                }
            }
            if end == reference.count {
                break;
            }
            cursor.offset = end;
        }
        if digest.clone().chain_update(b"]").finalize()[..] != reference.sha256 {
            return Err(DurableError::Conflict);
        }
        Ok(digest)
    }

    /// The child deployment cannot evaluate a parent's graph. Verify its
    /// entire event prefix, retaining only the header for the relationship.
    #[cfg(feature = "workflow")]
    pub(in crate::postgres) async fn parent_header(
        &self,
        run: &str,
        page_size: usize,
    ) -> Result<RunCheckpoint, DurableError> {
        let (cp, reference) = self
            .compact_header(run, page_size)
            .await?
            .ok_or(DurableError::Conflict)?;
        self.verify_pages(run, page_size, &reference, None).await?;
        Ok(cp)
    }

    // This backend clone is scoped to exactly one leased recovery. Neither
    // public reads nor a later owner may inherit its verified prefix.
    pub(in crate::postgres) async fn recovery_view(
        &mut self,
        run: &str,
        runtime: &InlineRuntime,
        page_size: usize,
    ) -> Result<Option<(RunCheckpoint, InlineRuntime)>, DurableError> {
        let Some((mut cp, reference)) = self.compact_header(run, page_size).await? else {
            return Ok(None);
        };
        let mut index =
            RecoveryHistory::new(runtime, &cp).map_err(|e| DurableError::Store(e.to_string()))?;
        let digest = self
            .verify_pages(run, page_size, &reference, Some(&mut index))
            .await?;
        let runtime = index
            .finish(&mut cp, reference.count)
            .map_err(|e| DurableError::Store(e.to_string()))?;
        self.window = Some(std::sync::Arc::new(Window {
            runtime: runtime.clone(),
            page_size,
            run: run.into(),
            revision: cp.checkpoint_version,
            count: reference.count,
            evidence: cp.events.clone(),
            digest,
        }));
        Ok(Some((cp, runtime)))
    }
}
