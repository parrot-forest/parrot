//! Versioned logical partition layouts for shard families.
//!
//! `Direct` preserves the historical key-to-ring routing. `Partitioned` maps
//! each key to a stable logical partition before selecting a physical member.
//! Layouts are immutable after installation and changes require migration.

use super::{error, segment, ActorResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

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
        if self.mode == PartitionMode::Direct {
            return Ok(0);
        }
        let mut digest = Sha256::new();
        digest.update(b"parrot-partition-v1");
        digest.update(self.hash_seed.to_be_bytes());
        match self.key_codec {
            PartitionKeyCodec::Utf8 => {
                digest.update((key.len() as u64).to_be_bytes());
                digest.update(key.as_bytes());
            }
            PartitionKeyCodec::LengthPrefixed => {
                let bytes = key.as_bytes();
                digest.update((bytes.len() as u32).to_be_bytes());
                digest.update(bytes);
            }
        }
        let bytes = digest.finalize();
        let mut value = [0_u8; 8];
        value.copy_from_slice(&bytes[..8]);
        Ok((u64::from_be_bytes(value) % self.partition_count as u64) as usize)
    }

    pub fn routing_key(&self, key: &str) -> ActorResult<String> {
        let partition = self.partition_for(key)?;
        if self.mode == PartitionMode::Direct {
            return Ok(key.to_owned());
        }
        Ok(format!(
            "{}@{}:{partition:08}",
            self.layout_id, self.revision
        ))
    }

    pub fn authority_group_for(&self, partition: usize) -> ActorResult<Option<&str>> {
        self.validate()?;
        if partition >= self.partition_count {
            return Err(error("shard partition is outside layout"));
        }
        Ok(self.authority_group_map.get(partition).map(String::as_str))
    }
}

#[cfg(feature = "scheme")]
mod scheme {
    use super::*;
    use parrot_scheme::{alist_get, parse_portable_sexpr, ConfigLoader, Datum, FromDatum};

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
            let lookup = |key: &str| {
                alist_get(datum, key).or_else(|| alist_get(datum, &key.replace('_', "-")))
            };
            let text = |key: &str| -> ActorResult<Option<String>> {
                lookup(key)
                    .map(|value| match value {
                        Datum::Symbol(value) | Datum::String(value) => Ok(value.clone()),
                        _ => Err(error(format!("partition layout field {key} must be text"))),
                    })
                    .transpose()
            };
            let number = |key: &str| -> ActorResult<Option<u64>> {
                lookup(key)
                    .map(|value| {
                        let value = i64::from_datum(value).map_err(|_| {
                            error(format!("partition layout field {key} must be an integer"))
                        })?;
                        u64::try_from(value).map_err(|_| {
                            error(format!("partition layout field {key} must be nonnegative"))
                        })
                    })
                    .transpose()
            };
            let mode = match text("mode")?.as_deref() {
                None | Some("direct") => PartitionMode::Direct,
                Some("partitioned") => PartitionMode::Partitioned,
                Some(_) => return Err(error("invalid partition layout mode")),
            };
            let hash_algorithm = match text("hash_algorithm")?.as_deref() {
                None | Some("sha256") => PartitionHashAlgorithm::Sha256,
                Some(_) => return Err(error("invalid partition layout hash algorithm")),
            };
            let key_codec = match text("key_codec")?.as_deref() {
                None | Some("utf8") => PartitionKeyCodec::Utf8,
                Some("length-prefixed") | Some("length_prefixed") => {
                    PartitionKeyCodec::LengthPrefixed
                }
                Some(_) => return Err(error("invalid partition layout key codec")),
            };
            let authority_group_map = match lookup("authority_group_map") {
                None => Vec::new(),
                Some(Datum::List(values, None)) => values
                    .iter()
                    .map(|value| match value {
                        Datum::Symbol(value) | Datum::String(value) => Ok(value.clone()),
                        _ => Err(error("authority_group_map entries must be text")),
                    })
                    .collect::<ActorResult<Vec<_>>>()?,
                Some(_) => return Err(error("authority_group_map must be a proper list")),
            };
            let layout = Self {
                layout_id: text("layout_id")?.unwrap_or_else(|| "direct".into()),
                revision: number("revision")?.unwrap_or(1),
                mode,
                partition_count: number("partition_count")?.unwrap_or(1) as usize,
                hash_algorithm,
                hash_seed: number("hash_seed")?.unwrap_or(0),
                key_codec,
                authority_group_map,
            };
            layout.validate()?;
            Ok(layout)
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
        let json = serde_json::to_string(&layout).unwrap();
        assert_eq!(
            serde_json::from_str::<PartitionLayout>(&json).unwrap(),
            layout
        );
        let toml = toml::to_string(&layout).unwrap();
        assert_eq!(toml::from_str::<PartitionLayout>(&toml).unwrap(), layout);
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
    }
}
