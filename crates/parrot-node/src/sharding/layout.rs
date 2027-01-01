//! Versioned logical partition layouts for shard families.
//!
//! `Direct` preserves the historical key-to-ring routing. `Partitioned` maps
//! each key to a stable logical partition before selecting a physical member.
//! Layouts are immutable after installation and changes require migration.

use super::{error, segment, ActorResult, ShardConfig};
use parrot_remote::roles::directory::{
    network::DirectoryHandle, DirectoryCapacity, DirectoryReserve,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PartitionMode {
    #[default]
    Direct,
    Partitioned,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PartitionKeyCodec {
    #[default]
    Utf8,
    LengthPrefixed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PartitionHashAlgorithm {
    #[default]
    Sha256,
    Fnv1aSplitMix64,
}

/// Stable logical partition layout shared by all language consumers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PartitionLayout {
    pub layout_id: String,
    pub revision: u64,
    pub mode: PartitionMode,
    pub partition_count: usize,
    pub hash_algorithm: PartitionHashAlgorithm,
    pub hash_seed: u64,
    pub key_codec: PartitionKeyCodec,
    /// Empty means the family's default authority group applies. Otherwise
    /// this vector must contain one valid group name per partition.
    pub authority_group_map: Vec<String>,
}

impl Default for PartitionLayout {
    fn default() -> Self {
        Self {
            layout_id: "direct".into(),
            revision: 1,
            mode: PartitionMode::Direct,
            partition_count: 1,
            hash_algorithm: PartitionHashAlgorithm::Sha256,
            hash_seed: 0,
            key_codec: PartitionKeyCodec::Utf8,
            authority_group_map: Vec::new(),
        }
    }
}

impl PartitionLayout {
    pub fn direct(layout_id: impl Into<String>) -> Self {
        Self {
            layout_id: layout_id.into(),
            ..Self::default()
        }
    }

    pub fn partitioned(layout_id: impl Into<String>, partition_count: usize) -> Self {
        Self {
            layout_id: layout_id.into(),
            mode: PartitionMode::Partitioned,
            partition_count,
            ..Self::default()
        }
    }

    /// Decode JSON configuration and apply the same admission checks as an
    /// installed layout.
    pub fn from_json(source: &str) -> ActorResult<Self> {
        let layout: Self = serde_json::from_str(source)
            .map_err(|e| error(format!("invalid partition layout JSON: {e}")))?;
        layout.validate()?;
        Ok(layout)
    }

    /// Decode TOML configuration and apply the same admission checks as an
    /// installed layout.
    pub fn from_toml(source: &str) -> ActorResult<Self> {
        let layout: Self = toml::from_str(source)
            .map_err(|e| error(format!("invalid partition layout TOML: {e}")))?;
        layout.validate()?;
        Ok(layout)
    }

    /// Serialize a validated layout as JSON for a deployment manifest.
    pub fn to_json(&self) -> ActorResult<String> {
        self.validate()?;
        serde_json::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode partition layout JSON: {e}")))
    }

    /// Serialize a validated layout as TOML for a static host configuration.
    pub fn to_toml(&self) -> ActorResult<String> {
        self.validate()?;
        toml::to_string_pretty(self)
            .map_err(|e| error(format!("cannot encode partition layout TOML: {e}")))
    }

    pub fn validate(&self) -> ActorResult<()> {
        if !segment(&self.layout_id, 128)
            || self.revision == 0
            || !(1..=1_048_576).contains(&self.partition_count)
        {
            return Err(error("invalid shard partition layout identity or size"));
        }
        if !self.authority_group_map.is_empty()
            && self.authority_group_map.len() != self.partition_count
        {
            return Err(error(
                "shard authority_group_map must be empty or cover every partition",
            ));
        }
        if self
            .authority_group_map
            .iter()
            .any(|group| !segment(group, 128))
        {
            return Err(error("invalid shard authority group in partition layout"));
        }
        if self.mode == PartitionMode::Direct && self.partition_count != 1 {
            return Err(error("direct shard layout must have one partition"));
        }
        Ok(())
    }

    pub fn partition_for(&self, key: &str) -> ActorResult<usize> {
        self.validate()?;
        if !segment(key, 256) {
            return Err(error("invalid shard entity key"));
        }
        Ok(self.partition_index(key))
    }

    // Only called for admitted keys on an immutable, validated installation.
    pub(super) fn partition_index(&self, key: &str) -> usize {
        if self.mode == PartitionMode::Direct {
            return 0;
        }
        let domain = match self.hash_algorithm {
            PartitionHashAlgorithm::Sha256 => b"parrot-partition-v1".as_slice(),
            PartitionHashAlgorithm::Fnv1aSplitMix64 => b"parrot-partition-fnv1a-split-mix64-v1",
        };
        let mut input = Vec::with_capacity(domain.len() + 8 + key.len() + 8);
        input.extend_from_slice(domain);
        input.extend_from_slice(&self.hash_seed.to_be_bytes());
        match self.key_codec {
            PartitionKeyCodec::Utf8 => {
                input.extend_from_slice(&(key.len() as u64).to_be_bytes());
                input.extend_from_slice(key.as_bytes());
            }
            PartitionKeyCodec::LengthPrefixed => {
                let bytes = key.as_bytes();
                input.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                input.extend_from_slice(bytes);
            }
        }
        let value = match self.hash_algorithm {
            PartitionHashAlgorithm::Sha256 => {
                let digest = Sha256::digest(&input);
                u64::from_be_bytes(digest[..8].try_into().expect("SHA-256 has 8-byte prefix"))
            }
            PartitionHashAlgorithm::Fnv1aSplitMix64 => fnv1a_split_mix64(&input),
        };
        (value % self.partition_count as u64) as usize
    }

    pub(super) fn partition_token(&self, key: &str) -> String {
        self.token(self.partition_index(key))
    }

    fn token(&self, partition: usize) -> String {
        format!("{}@{}:{partition:08}", self.layout_id, self.revision)
    }

    pub fn routing_key(&self, key: &str) -> ActorResult<String> {
        let partition = self.partition_for(key)?;
        if self.mode == PartitionMode::Direct {
            return Ok(key.to_owned());
        }
        Ok(self.token(partition))
    }

    pub fn authority_group_for(&self, partition: usize) -> ActorResult<Option<&str>> {
        self.validate()?;
        if partition >= self.partition_count {
            return Err(error("shard partition is outside layout"));
        }
        Ok(self.authority_group_map.get(partition).map(String::as_str))
    }

    /// Check the target layout against local Directory replicas before expansion.
    /// Inputs are unprefixed entity keys. Include estimated checkpoint growth
    /// in each reserve. Reports cover applied state only and do not reserve space.
    pub async fn preflight_authorities(
        &self,
        config: &ShardConfig,
        groups: &BTreeMap<String, (DirectoryHandle, DirectoryReserve)>,
        planned: &[&str],
        migrating: &[&str],
    ) -> ActorResult<BTreeMap<String, DirectoryCapacity>> {
        self.preflight_resources(config, groups, planned, migrating, false)
            .await
    }

    /// Count distinct partition resources for install_managed_partitions.
    /// This does not reduce per-key resident or admission budgets.
    pub async fn preflight_managed_partitions(
        &self,
        config: &ShardConfig,
        groups: &BTreeMap<String, (DirectoryHandle, DirectoryReserve)>,
        planned: &[&str],
        migrating: &[&str],
    ) -> ActorResult<BTreeMap<String, DirectoryCapacity>> {
        if self.mode != PartitionMode::Partitioned {
            return Err(error("managed ownership requires a partitioned layout"));
        }
        self.preflight_resources(config, groups, planned, migrating, true)
            .await
    }

    async fn preflight_resources(
        &self,
        config: &ShardConfig,
        groups: &BTreeMap<String, (DirectoryHandle, DirectoryReserve)>,
        planned: &[&str],
        migrating: &[&str],
        managed: bool,
    ) -> ActorResult<BTreeMap<String, DirectoryCapacity>> {
        self.validate()?;
        if !segment(&config.name, 64)
            || config.authority_timeout.is_zero()
            || config.authority_timeout > std::time::Duration::from_secs(60)
        {
            return Err(error("invalid shard capacity preview configuration"));
        }
        let mut inputs = BTreeMap::new();
        if self.authority_group_map.is_empty() {
            inputs.insert(config.directory_group.as_str(), BTreeMap::new());
        } else {
            for group in &self.authority_group_map {
                inputs.entry(group.as_str()).or_default();
            }
        }
        let prefix = format!("/shards/{}/", config.name);
        for (index, keys) in [planned, migrating].into_iter().enumerate() {
            for key in keys {
                if !segment(key, 256) {
                    return Err(error("invalid shard entity key"));
                }
                let partition = self.partition_index(key);
                let group = self
                    .authority_group_map
                    .get(partition)
                    .unwrap_or(&config.directory_group);
                // Planned keys take precedence when a key is also migrating.
                let unique = inputs
                    .get_mut(group.as_str())
                    .expect("validated authority map");
                let resource = if managed {
                    super::managed::resource(&prefix, partition)
                } else {
                    format!("{prefix}{key}")
                };
                unique.entry(resource).or_insert(index);
                if unique.len() > DirectoryCapacity::RECORD_LIMIT {
                    return Err(error(format!(
                        "Directory record budget exceeded for {group}"
                    )));
                }
            }
        }
        let mut reports = BTreeMap::new();
        for (group, unique) in inputs {
            let (handle, reserve) = groups
                .get(group)
                .ok_or_else(|| error(format!("missing capacity replica for {group}")))?;
            let mut resources = [Vec::new(), Vec::new()];
            for (resource, index) in unique {
                resources[index].push(resource);
            }
            let [planned, migrating] = resources;
            let planned = planned.iter().map(String::as_str).collect::<Vec<_>>();
            let migrating = migrating.iter().map(String::as_str).collect::<Vec<_>>();
            let report = tokio::time::timeout(
                config.authority_timeout,
                handle.capacity_report(&planned, &migrating, *reserve),
            )
            .await
            .map_err(|_| error(format!("capacity preview timed out for {group}")))?
            .map_err(|failure| error(format!("capacity preview for {group} failed: {failure}")))?;
            if report.group != group {
                return Err(error(format!("wrong capacity replica for {group}")));
            }
            if report.remaining_records().is_none() {
                return Err(error(format!(
                    "Directory record budget exceeded for {group}"
                )));
            }
            if report.remaining_snapshot_bytes().is_none() {
                return Err(error(format!(
                    "Directory snapshot budget exceeded for {group}"
                )));
            }
            reports.insert(group.to_owned(), report);
        }
        Ok(reports)
    }
}

fn fnv1a_split_mix64(data: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    let mut value = hash.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(feature = "scheme")]
mod scheme {
    use super::*;
    use crate::sharding::policy::scheme::{fields, unsigned};
    use parrot_scheme::{parse_portable_sexpr, ConfigLoader, Datum};

    fn text(value: &Datum) -> ActorResult<&str> {
        match value {
            Datum::Symbol(s) | Datum::String(s) => Ok(s),
            _ => Err(error("expected partition layout symbol or string")),
        }
    }

    impl PartitionLayout {
        pub fn from_sexp(source: &str) -> ActorResult<Self> {
            let datum = parse_portable_sexpr(source)
                .map_err(|e| error(format!("invalid partition layout datum: {e}")))?;
            Self::from_scheme_datum(&datum)
        }

        pub fn from_scheme(source: &str) -> ActorResult<Self> {
            let datum = ConfigLoader::load_l1_datum(source)
                .map_err(|e| error(format!("invalid partition layout expression: {e}")))?;
            Self::from_scheme_datum(&datum)
        }

        pub fn from_scheme_datum(datum: &Datum) -> ActorResult<Self> {
            let mut layout = Self::default();
            for (name, value) in fields(datum)? {
                match name.as_str() {
                    "layout_id" => layout.layout_id = text(value)?.into(),
                    "revision" => layout.revision = unsigned(value, &name)?,
                    "partition_count" => {
                        layout.partition_count = usize::try_from(unsigned(value, &name)?)
                            .map_err(|_| error("partition count overflow"))?
                    }
                    "hash_seed" => layout.hash_seed = unsigned(value, &name)?,
                    "mode" => {
                        layout.mode = match text(value)? {
                            "direct" => PartitionMode::Direct,
                            "partitioned" => PartitionMode::Partitioned,
                            _ => return Err(error("invalid partition layout mode")),
                        }
                    }
                    "hash_algorithm" => {
                        layout.hash_algorithm = match text(value)? {
                            "sha256" => PartitionHashAlgorithm::Sha256,
                            "fnv1a-split-mix64" | "fnv1a" => {
                                PartitionHashAlgorithm::Fnv1aSplitMix64
                            }
                            _ => return Err(error("invalid partition hash algorithm")),
                        }
                    }
                    "key_codec" => {
                        layout.key_codec = match text(value)? {
                            "utf8" => PartitionKeyCodec::Utf8,
                            "length-prefixed" | "length_prefixed" => {
                                PartitionKeyCodec::LengthPrefixed
                            }
                            _ => return Err(error("invalid partition layout key codec")),
                        }
                    }
                    "authority_group_map" => {
                        let Datum::List(groups, None) = value else {
                            return Err(error("authority_group_map must be a proper list"));
                        };
                        layout.authority_group_map = groups
                            .iter()
                            .map(|v| text(v).map(str::to_owned))
                            .collect::<ActorResult<_>>()?;
                    }
                    _ => return Err(error(format!("invalid partition layout field {name}"))),
                }
            }
            layout.validate()?;
            Ok(layout)
        }

        /// Serialize a validated layout as a portable Scheme association list.
        pub fn to_sexp(&self) -> ActorResult<String> {
            self.validate()?;
            let groups = self
                .authority_group_map
                .iter()
                .map(|group| format!("\"{group}\""))
                .collect::<Vec<_>>()
                .join(" ");
            Ok(format!(
                "((layout-id . \"{}\") (revision . {}) (mode . {}) \
(partition-count . {}) (hash-algorithm . {}) (hash-seed . {}) \
(key-codec . {}) (authority-group-map . ({})))",
                self.layout_id,
                self.revision,
                match self.mode {
                    PartitionMode::Direct => "direct",
                    PartitionMode::Partitioned => "partitioned",
                },
                self.partition_count,
                match self.hash_algorithm {
                    PartitionHashAlgorithm::Sha256 => "sha256",
                    PartitionHashAlgorithm::Fnv1aSplitMix64 => "fnv1a-split-mix64",
                },
                self.hash_seed,
                match self.key_codec {
                    PartitionKeyCodec::Utf8 => "utf8",
                    PartitionKeyCodec::LengthPrefixed => "length-prefixed",
                },
                groups
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_layout_preserves_key_routing() {
        let layout = PartitionLayout::direct("orders");
        assert_eq!(layout.partition_for("a-1").unwrap(), 0);
        assert_eq!(layout.routing_key("a-1").unwrap(), "a-1");
        assert_eq!(layout.authority_group_for(0).unwrap(), None);
    }

    #[test]
    fn partitioned_layout_is_deterministic_and_versioned() {
        let mut layout = PartitionLayout::partitioned("orders", 32);
        layout.revision = 7;
        layout.hash_seed = 42;
        let first = layout.partition_for("customer-1").unwrap();
        assert_eq!(layout.partition_for("customer-1").unwrap(), first);
        assert_ne!(layout.routing_key("customer-1").unwrap(), "customer-1");
        assert!(layout
            .routing_key("customer-1")
            .unwrap()
            .starts_with("orders@7:"));
    }

    #[test]
    fn alternate_partition_hash_algorithm_is_deterministic_and_distinct() {
        let mut sha = PartitionLayout::partitioned("orders", 32);
        sha.hash_seed = 42;
        let mut fnv = sha.clone();
        fnv.hash_algorithm = PartitionHashAlgorithm::Fnv1aSplitMix64;
        for (key, expected) in [("customer-1", 27), ("sensor-42", 4), ("cafe", 25)] {
            assert_eq!(fnv.partition_for(key).unwrap(), expected);
            assert_eq!(
                fnv.partition_for(key).unwrap(),
                fnv.partition_for(key).unwrap()
            );
        }
        assert_ne!(
            sha.partition_for("customer-1").unwrap(),
            fnv.partition_for("customer-1").unwrap()
        );
    }

    #[test]
    fn cross_language_key_vectors_are_fixed_for_each_codec() {
        let keys = ["customer-1", "customer-2", "sensor-42", "a_0", "z-99"];
        let expected = [
            (PartitionKeyCodec::Utf8, [24, 17, 23, 28, 29]),
            (PartitionKeyCodec::LengthPrefixed, [11, 27, 24, 5, 30]),
        ];
        for (codec, partitions) in expected {
            let layout = PartitionLayout {
                layout_id: "orders".into(),
                revision: 7,
                mode: PartitionMode::Partitioned,
                partition_count: 32,
                hash_algorithm: PartitionHashAlgorithm::Sha256,
                hash_seed: 42,
                key_codec: codec,
                authority_group_map: Vec::new(),
            };
            let actual = keys
                .iter()
                .map(|key| layout.partition_for(key).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(actual, partitions);
        }
    }

    #[test]
    fn shared_partition_layout_fixture_matches_rust_contract() {
        for line in include_str!("../../../../protocol/vectors/partition-layout-v1.tsv").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<_> = line.split('\t').collect();
            assert_eq!(fields.len(), 10, "malformed vector: {line}");
            let layout = PartitionLayout {
                layout_id: fields[2].to_owned(),
                revision: fields[3].parse().unwrap(),
                mode: match fields[1] {
                    "direct" => PartitionMode::Direct,
                    "partitioned" => PartitionMode::Partitioned,
                    other => panic!("unknown mode {other}"),
                },
                partition_count: fields[4].parse().unwrap(),
                hash_algorithm: PartitionHashAlgorithm::Sha256,
                hash_seed: fields[5].parse().unwrap(),
                key_codec: match fields[6] {
                    "utf8" => PartitionKeyCodec::Utf8,
                    "length-prefixed" => PartitionKeyCodec::LengthPrefixed,
                    other => panic!("unknown codec {other}"),
                },
                authority_group_map: Vec::new(),
            };
            assert_eq!(
                layout.partition_for(fields[7]).unwrap(),
                fields[8].parse::<usize>().unwrap(),
                "{}",
                fields[0]
            );
            assert_eq!(
                layout.routing_key(fields[7]).unwrap(),
                fields[9],
                "{}",
                fields[0]
            );
        }
    }

    #[test]
    fn shared_partition_algorithm_fixture_matches_rust_contract() {
        for line in
            include_str!("../../../../protocol/vectors/partition-layout-algorithms-v1.tsv").lines()
        {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<_> = line.split('\t').collect();
            assert_eq!(fields.len(), 11, "malformed algorithm vector: {line}");
            let layout = PartitionLayout {
                layout_id: fields[3].to_owned(),
                revision: fields[4].parse().unwrap(),
                mode: PartitionMode::Partitioned,
                partition_count: fields[5].parse().unwrap(),
                hash_algorithm: match fields[1] {
                    "fnv1a-split-mix64" => PartitionHashAlgorithm::Fnv1aSplitMix64,
                    other => panic!("unknown partition hash algorithm {other}"),
                },
                hash_seed: fields[6].parse().unwrap(),
                key_codec: match fields[7] {
                    "utf8" => PartitionKeyCodec::Utf8,
                    "length-prefixed" => PartitionKeyCodec::LengthPrefixed,
                    other => panic!("unknown codec {other}"),
                },
                authority_group_map: Vec::new(),
            };
            assert_eq!(
                layout.partition_for(fields[8]).unwrap(),
                fields[9].parse::<usize>().unwrap(),
                "{}",
                fields[0]
            );
            assert_eq!(
                layout.routing_key(fields[8]).unwrap(),
                fields[10],
                "{}",
                fields[0]
            );
        }
    }

    #[test]
    fn malformed_layout_is_rejected_without_partial_state() {
        let mut layout = PartitionLayout::partitioned("orders", 4);
        layout.authority_group_map = vec!["directory".into()];
        assert!(layout.validate().is_err());
        layout.authority_group_map = vec!["directory".into(); 4];
        assert!(layout.validate().is_ok());
        layout.mode = PartitionMode::Direct;
        assert!(layout.validate().is_err());
    }

    #[test]
    fn serde_round_trip_matches_toml_and_json() {
        let layout = PartitionLayout {
            layout_id: "orders".into(),
            revision: 3,
            mode: PartitionMode::Partitioned,
            partition_count: 8,
            hash_algorithm: PartitionHashAlgorithm::Sha256,
            hash_seed: 9,
            key_codec: PartitionKeyCodec::LengthPrefixed,
            authority_group_map: vec!["directory-a".into(); 8],
        };
        let json = layout.to_json().unwrap();
        assert_eq!(PartitionLayout::from_json(&json).unwrap(), layout);
        let toml = layout.to_toml().unwrap();
        assert_eq!(PartitionLayout::from_toml(&toml).unwrap(), layout);

        let mut alternate = layout.clone();
        alternate.hash_algorithm = PartitionHashAlgorithm::Fnv1aSplitMix64;
        let json = alternate.to_json().unwrap();
        let toml = alternate.to_toml().unwrap();
        assert_eq!(PartitionLayout::from_json(&json).unwrap(), alternate);
        assert_eq!(PartitionLayout::from_toml(&toml).unwrap(), alternate);
    }

    #[cfg(feature = "scheme")]
    #[test]
    fn scheme_alist_is_first_class_layout_input() {
        let layout = PartitionLayout::from_sexp(
            "((layout-id . \"orders\") (revision . 2) (mode . partitioned) (partition-count . 4) (hash-seed . 9) (key-codec . length-prefixed) (authority-group-map . (\"a\" \"a\" \"b\" \"b\")))",
        )
        .unwrap();
        assert_eq!(layout.layout_id, "orders");
        assert_eq!(layout.mode, PartitionMode::Partitioned);
        assert_eq!(layout.partition_count, 4);
        assert_eq!(layout.authority_group_for(2).unwrap(), Some("b"));
        let alternate = PartitionLayout::from_sexp(
            "((mode . partitioned) (partition-count . 4) (hash-algorithm . fnv1a-split-mix64))",
        )
        .unwrap();
        assert_eq!(
            alternate.hash_algorithm,
            PartitionHashAlgorithm::Fnv1aSplitMix64
        );
        let alternate_sexp = alternate.to_sexp().unwrap();
        assert!(alternate_sexp.contains("(hash-algorithm . fnv1a-split-mix64)"));
        assert_eq!(
            PartitionLayout::from_sexp(&alternate_sexp).unwrap(),
            alternate
        );
        assert_eq!(
            PartitionLayout::from_sexp(&layout.to_sexp().unwrap()).unwrap(),
            layout
        );
        let computed = PartitionLayout::from_scheme(
            "(list (cons 'mode 'partitioned) (cons 'partition-count (* 2 2)))",
        )
        .unwrap();
        assert_eq!(computed.partition_count, 4);
        for bad in [
            "4",
            "((layout-iid sample))",
            "((hash-seed 2)(hash_seed 3))",
            "((partition_count 2.0))",
            "((mode extra bogus))",
            "((revision -1))",
            "((hash-algorithm unknown))",
            "((authority_group-map (g)))",
        ] {
            assert!(PartitionLayout::from_sexp(bad).is_err(), "{bad}");
        }
    }
}
