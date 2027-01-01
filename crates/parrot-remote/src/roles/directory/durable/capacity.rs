// SPDX-License-Identifier: AGPL-3.0-only
use super::super::ownership;
use super::*;

#[cfg(test)]
mod tests;

/// Soft headroom for one group. Includes migration traffic and caller-estimated
/// future growth, which cannot be derived from resource names alone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DirectoryReserve {
    pub records: usize,
    pub snapshot_bytes: usize,
}

/// Size of the applied prefix after history pruning, using the configured codec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotFootprint {
    Encoded(usize),
    ExceedsLimit,
}

/// Local diagnostic, never a lease, admission ticket or quorum read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryCapacity {
    pub group: String,
    pub applied_index: LogIndex,
    pub applied_term: Term,
    pub compressed: bool,
    pub held: usize,
    pub released: usize,
    pub ownership_receipts: usize,
    pub retained_receipts: usize,
    pub new_planned: usize,
    pub new_migration: usize,
    pub record_limit: usize,
    pub snapshot_limit: usize,
    pub footprint: SnapshotFootprint,
    pub reserve: DirectoryReserve,
}

impl DirectoryCapacity {
    /// Upper bound on distinct resources, including released records.
    pub const RECORD_LIMIT: usize = ownership::MAX_RESOURCES;

    /// None means an overrun. Exactly zero remaining still fits.
    pub fn remaining_records(&self) -> Option<usize> {
        self.record_limit
            .checked_sub(self.held)?
            .checked_sub(self.released)?
            .checked_sub(self.new_planned)?
            .checked_sub(self.new_migration)?
            .checked_sub(self.reserve.records)
    }

    /// Remaining bytes of the current checkpoint after the caller's reserve.
    /// Prospective keys do not determine future receipt or value sizes.
    pub fn remaining_snapshot_bytes(&self) -> Option<usize> {
        let SnapshotFootprint::Encoded(bytes) = self.footprint else {
            return None;
        };
        self.snapshot_limit
            .checked_sub(bytes)?
            .checked_sub(self.reserve.snapshot_bytes)
    }
}

impl DurableDirectory {
    pub(super) fn encode_checkpoint(
        &self,
        term: Term,
        state: &ownership::State,
    ) -> Result<Vec<u8>, DirectoryApplyError> {
        let encode = if self.compressed_snapshots {
            checkpoint::encode_compressed
        } else {
            checkpoint::encode
        };
        encode(
            self.applied,
            term,
            &self.sm,
            &self.requests,
            state,
            &self.floors,
        )
    }

    /// Dry run one group on the owner thread. Overlapping keys count once,
    /// with existing records taking precedence over planned and migration keys.
    /// This performs checkpoint-sized work and excludes uncommitted entries.
    /// Use for maintenance, never on the per-message admission path.
    pub fn capacity_report(
        &self,
        planned: &[&str],
        migrating: &[&str],
        reserve: DirectoryReserve,
    ) -> Result<DirectoryCapacity, DurableDirectoryError> {
        self.check()?;
        let mut keys = HashSet::new();
        let mut new_planned = 0;
        for (i, &key) in planned.iter().chain(migrating).enumerate() {
            ownership::validate_resource(key)?;
            if !self.ownership.allocated(key) && keys.insert(key) && i < planned.len() {
                new_planned += 1;
            }
        }
        let applied_term = if self.applied == self.raft.snapshot_index() {
            self.raft.snapshot().map_or(0, |s| s.term)
        } else {
            self.raft.log()[(self.applied - self.raft.snapshot_index() - 1) as usize].term
        };
        let (held, released, ownership_receipts) = self.ownership.occupancy();
        let mut pruned = self.ownership.clone();
        pruned.prune(&self.floors);
        let retained_receipts = pruned.occupancy().2;
        let footprint = match self.encode_checkpoint(applied_term, &pruned) {
            Ok(bytes) => SnapshotFootprint::Encoded(bytes.len()),
            Err(DirectoryApplyError::Capacity) => SnapshotFootprint::ExceedsLimit,
            Err(error) => return Err(error.into()),
        };
        Ok(DirectoryCapacity {
            group: self.group.clone(),
            applied_index: self.applied,
            applied_term,
            compressed: self.compressed_snapshots,
            held,
            released,
            ownership_receipts,
            retained_receipts,
            new_planned,
            new_migration: keys.len() - new_planned,
            record_limit: ownership::MAX_RESOURCES,
            snapshot_limit: checkpoint::MAX_BYTES,
            footprint,
            reserve,
        })
    }
}
