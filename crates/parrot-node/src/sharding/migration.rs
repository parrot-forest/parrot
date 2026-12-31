//! Versioned, resumable shard layout migration state.
//!
//! The controller is deliberately independent from the transport and storage
//! implementation.  Callers can persist the plan in their control plane,
//! resume it after a process restart, and only apply a plan whose source
//! layout is still installed.  Directory authority changes are a separate
//! operation and are rejected here.

use super::{error, segment, ActorResult, PartitionLayout};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardMigrationPhase {
    Prepare,
    Drain,
    Transfer,
    Acquire,
    Commit,
    Complete,
    Aborted,
}

impl ShardMigrationPhase {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted)
    }
}

/// A persisted layout migration.  The layouts are copied into the plan so a
/// retry cannot silently use a later operator configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardMigrationPlan {
    pub plan_id: String,
    pub family: String,
    pub source: PartitionLayout,
    pub target: PartitionLayout,
    pub phase: ShardMigrationPhase,
    /// Last key successfully transferred.  The value is an opaque key cursor
    /// and is optional for in-memory or empty families.
    pub key_cursor: Option<String>,
}

impl ShardMigrationPlan {
    pub fn new(
        family: impl Into<String>,
        source: PartitionLayout,
        target: PartitionLayout,
    ) -> ActorResult<Self> {
        let family = family.into();
        if !segment(&family, 64) {
            return Err(error("invalid shard migration family"));
        }
        source.validate()?;
        target.validate()?;
        if source.layout_id != target.layout_id {
            return Err(error("shard migration cannot change layout identity"));
        }
        if target.revision <= source.revision {
            return Err(error("shard migration target revision must increase"));
        }
        if source.authority_group_map != target.authority_group_map {
            return Err(error(
                "shard migration cannot change Directory authority groups",
            ));
        }
        Ok(Self {
            plan_id: uuid::Uuid::new_v4().to_string(),
            family,
            source,
            target,
            phase: ShardMigrationPhase::Prepare,
            key_cursor: None,
        })
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.family, 64) || self.plan_id.is_empty() || self.plan_id.len() > 128 {
            return Err(error("invalid shard migration identity"));
        }
        Self::new(
            self.family.clone(),
            self.source.clone(),
            self.target.clone(),
        )
        .map(|_| ())
    }

    pub fn advance(&mut self) -> ActorResult<ShardMigrationPhase> {
        let next = match self.phase {
            ShardMigrationPhase::Prepare => ShardMigrationPhase::Drain,
            ShardMigrationPhase::Drain => ShardMigrationPhase::Transfer,
            ShardMigrationPhase::Transfer => ShardMigrationPhase::Acquire,
            ShardMigrationPhase::Acquire => ShardMigrationPhase::Commit,
            ShardMigrationPhase::Commit => ShardMigrationPhase::Complete,
            ShardMigrationPhase::Complete => {
                return Err(error("completed shard migration cannot advance"))
            }
            ShardMigrationPhase::Aborted => {
                return Err(error("aborted shard migration cannot advance"))
            }
        };
        self.phase = next;
        Ok(next)
    }

    pub fn abort(&mut self) -> ActorResult<()> {
        if self.phase == ShardMigrationPhase::Complete {
            return Err(error("completed shard migration cannot be aborted"));
        }
        self.phase = ShardMigrationPhase::Aborted;
        Ok(())
    }

    pub fn set_key_cursor(&mut self, cursor: impl Into<String>) -> ActorResult<()> {
        if !matches!(self.phase, ShardMigrationPhase::Transfer) {
            return Err(error("shard migration key cursor requires transfer phase"));
        }
        let cursor = cursor.into();
        if !segment(&cursor, 256) {
            return Err(error("invalid shard migration key cursor"));
        }
        if self
            .key_cursor
            .as_ref()
            .is_some_and(|previous| cursor < *previous)
        {
            return Err(error("shard migration key cursor moved backwards"));
        }
        self.key_cursor = Some(cursor);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layouts() -> (PartitionLayout, PartitionLayout) {
        let source = PartitionLayout::partitioned("orders", 4);
        let mut target = source.clone();
        target.revision = 2;
        (source, target)
    }

    #[test]
    fn migration_is_strictly_monotonic_and_serializable() {
        let (source, target) = layouts();
        let mut plan = ShardMigrationPlan::new("orders", source, target).unwrap();
        for phase in [
            ShardMigrationPhase::Drain,
            ShardMigrationPhase::Transfer,
            ShardMigrationPhase::Acquire,
            ShardMigrationPhase::Commit,
            ShardMigrationPhase::Complete,
        ] {
            assert_eq!(plan.advance().unwrap(), phase);
        }
        assert!(plan.advance().is_err());
        let json = serde_json::to_string(&plan).unwrap();
        assert_eq!(
            serde_json::from_str::<ShardMigrationPlan>(&json).unwrap(),
            plan
        );
    }

    #[test]
    fn migration_rejects_authority_changes_and_backward_cursors() {
        let (source, mut target) = layouts();
        target.authority_group_map = vec!["other".into(); 4];
        assert!(ShardMigrationPlan::new("orders", source.clone(), target).is_err());
        let mut plan = ShardMigrationPlan::new("orders", source, layouts().1).unwrap();
        plan.advance().unwrap();
        plan.advance().unwrap();
        plan.set_key_cursor("key-2").unwrap();
        assert!(plan.set_key_cursor("key-1").is_err());
        assert!(plan.abort().is_ok());
        assert!(plan.advance().is_err());
    }
}
