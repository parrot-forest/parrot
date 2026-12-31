// SPDX-License-Identifier: AGPL-3.0-only
use super::{error, segment, ActorResult, Duration, ShardConfig};

#[cfg(feature = "scheme")]
pub(super) mod scheme;

/// Per-family installation settings. The policy is immutable for the lifetime
/// of a router. All members must use the same virtual node count. Changing it
/// requires a coordinated drain and reinstallation of the entire family.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShardHostPolicy {
    /// Maximum explicit routes, also checked on update_members.
    pub max_members: usize,
    /// Hash ring points per member, independent of logical partition count.
    pub vnodes_per_member: usize,
    /// Direct entity workers under each local supervisor.
    pub workers_per_supervisor: usize,
    /// Upper bound on local worker supervisors, created lazily.
    pub max_supervisors: usize,
    /// Concurrent ownership operations in the local host.
    pub authority_parallelism: usize,
    /// Delay between placement observations when monitoring is active.
    pub observation_interval_ms: u64,
    /// Connection timeout for a direct reachability probe.
    pub probe_dial_timeout_ms: u64,
    /// Maximum direct probes in progress at once.
    pub probe_parallelism: usize,
    /// Failed observations before removal. Inconclusive results do not count.
    pub probe_failure_threshold: u8,
}

impl Default for ShardHostPolicy {
    fn default() -> Self {
        Self {
            max_members: 64,
            vnodes_per_member: 256,
            workers_per_supervisor: 512,
            max_supervisors: 512,
            authority_parallelism: 16,
            observation_interval_ms: 250,
            probe_dial_timeout_ms: 500,
            probe_parallelism: 8,
            probe_failure_threshold: 2,
        }
    }
}

impl ShardHostPolicy {
    /// Check local budgets before allocating a host. Directory capacity and
    /// identity validation remain authoritative at their respective owners.
    pub fn validate(&self, config: &ShardConfig) -> ActorResult<()> {
        if !segment(&config.name, 64)
            || !(1..=4096).contains(&config.max_entities)
            || !(1..=4096).contains(&config.max_inflight)
            || config.authority_timeout.is_zero()
            || config.authority_timeout > Duration::from_secs(60)
        {
            return Err(error("invalid shard configuration"));
        }
        if !(1..=64).contains(&self.max_members) || config.members.len() > self.max_members {
            return Err(error("invalid shard max_members or initial member count"));
        }
        // Keep the historical worst-case ring allocation even for sparse layouts.
        if !(1..=(64 * 256 / self.max_members)).contains(&self.vnodes_per_member) {
            return Err(error("invalid shard vnodes_per_member for member budget"));
        }
        // Reserve half of both direct child registries for lifecycle notifications.
        if !(1..=512).contains(&self.workers_per_supervisor)
            || !(1..=512).contains(&self.max_supervisors)
            || config.max_entities.div_ceil(self.workers_per_supervisor) > self.max_supervisors
        {
            return Err(error("invalid shard supervisor capacity for max_entities"));
        }
        if !(1..=4096).contains(&self.authority_parallelism) {
            return Err(error("invalid shard authority_parallelism"));
        }
        if !(1..=60_000).contains(&self.observation_interval_ms)
            || !(1..=60_000).contains(&self.probe_dial_timeout_ms)
            || !(1..=64).contains(&self.probe_parallelism)
            || self.probe_failure_threshold == 0
        {
            return Err(error("invalid shard observation or probe policy"));
        }
        Ok(())
    }
}
