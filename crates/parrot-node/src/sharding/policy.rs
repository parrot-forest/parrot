// SPDX-License-Identifier: AGPL-3.0-only
use super::{error, segment, ActorResult, Duration, ShardConfig};
use parrot_remote::sharding::HashRingAlgorithm;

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
    /// Immutable direct-ring hash seed. Zero preserves historical placement.
    /// Changing it requires a coordinated drain and reinstallation.
    pub hash_seed: u64,
    /// Hash algorithm for the direct ring. The default preserves legacy routes.
    pub hash_algorithm: HashRingAlgorithm,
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
            hash_seed: 0,
            hash_algorithm: HashRingAlgorithm::default(),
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
    /// Decode JSON configuration and apply the same admission checks used by
    /// the installation APIs.
    pub fn from_json(source: &str, config: &ShardConfig) -> ActorResult<Self> {
        let policy: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid shard policy JSON: {e}")))?;
        policy.validate(config)?;
        Ok(policy)
    }

    /// Decode TOML configuration and apply the same admission checks used by
    /// the installation APIs.
    pub fn from_toml(source: &str, config: &ShardConfig) -> ActorResult<Self> {
        let policy: Self =
            toml::from_str(source).map_err(|e| error(format!("invalid shard policy TOML: {e}")))?;
        policy.validate(config)?;
        Ok(policy)
    }

    /// Serialize a validated policy as JSON for a deployment manifest.
    pub fn to_json(&self, config: &ShardConfig) -> ActorResult<String> {
        self.validate(config)?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard policy JSON: {e}")))
    }

    /// Serialize a validated policy as TOML for a static host configuration.
    pub fn to_toml(&self, config: &ShardConfig) -> ActorResult<String> {
        self.validate(config)?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode shard policy TOML: {e}")))
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sharding::ShardConfig;

    fn config() -> ShardConfig {
        ShardConfig::new("orders", Vec::new(), "directory", Vec::new())
    }

    #[test]
    fn json_and_toml_round_trip_through_validated_api() {
        let config = config();
        let policy = ShardHostPolicy {
            max_members: 8,
            vnodes_per_member: 32,
            probe_failure_threshold: 3,
            ..Default::default()
        };
        let json = policy.to_json(&config).unwrap();
        let toml = policy.to_toml(&config).unwrap();
        assert_eq!(ShardHostPolicy::from_json(&json, &config).unwrap(), policy);
        assert_eq!(ShardHostPolicy::from_toml(&toml, &config).unwrap(), policy);
    }

    #[test]
    fn structured_decoders_reject_unknown_fields_and_invalid_limits() {
        let config = config();
        assert!(ShardHostPolicy::from_json(r#"{"max_members":8,"unknown":1}"#, &config).is_err());
        assert!(ShardHostPolicy::from_toml("max_members = 0\n", &config).is_err());
    }

    #[test]
    fn hash_seed_is_part_of_all_serialized_policy_forms() {
        let config = config();
        let policy = ShardHostPolicy {
            max_members: 8,
            vnodes_per_member: 32,
            hash_seed: 42,
            hash_algorithm: HashRingAlgorithm::Sha256,
            ..Default::default()
        };
        let json = policy.to_json(&config).unwrap();
        let toml = policy.to_toml(&config).unwrap();
        assert!(json.contains("\"hash_seed\": 42"));
        assert!(json.contains("\"hash_algorithm\": \"sha256\""));
        assert!(toml.contains("hash_seed = 42"));
        assert!(toml.contains("hash_algorithm = \"sha256\""));
        assert_eq!(ShardHostPolicy::from_json(&json, &config).unwrap(), policy);
        assert_eq!(ShardHostPolicy::from_toml(&toml, &config).unwrap(), policy);
        #[cfg(feature = "scheme")]
        {
            let sexp = policy.to_sexp(&config).unwrap();
            assert!(sexp.contains("(hash-seed . 42)"));
            assert!(sexp.contains("(hash-algorithm . sha256)"));
            assert_eq!(ShardHostPolicy::from_sexp(&sexp, &config).unwrap(), policy);
        }
    }
}
